using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("telemetry")]
public sealed class TraceCorrelationTests
{
    private const string First = "00-11111111111111111111111111111111-1111111111111111-01";
    private const string Second = "00-22222222222222222222222222222222-2222222222222222-01";
    private const string Private = "private-marker-129";

    [Fact]
    public async Task Concurrent_sdk_producers_correlate_both_subscription_copies_and_settlements()
    {
        var spans = new ConcurrentQueue<Activity>();
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = Listen(spans, sdk: true, expectedBrokerSpans: 10, stopped: stopped);
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.AddTopic(Broker.Configuration.ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"first"},{"Name":"second"}]}]}]}}
            """).Topics.Single());
        host.Start();
        await using var client = Client(port);
        await using var sender = client.CreateSender("events");

        async Task<Activity> Send(string body)
        {
            using var producer = new Activity("producer")
                .SetParentId(ActivityTraceId.CreateRandom(), ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded)
                .AddBaggage("secret", Private).Start();
            producer.TraceStateString = "vendor=" + Private;
            await sender.SendMessageAsync(new ServiceBusMessage(body)
            {
                ApplicationProperties = { ["custom"] = Private }
            });
            Assert.Same(producer, Activity.Current);
            var sdkMessage = spans.SingleOrDefault(span =>
                span.Source.Name == "Azure.Messaging.ServiceBus.Message" && span.TraceId == producer.TraceId);
            if (Environment.GetEnvironmentVariable("AZURE_EXPERIMENTAL_ENABLE_ACTIVITY_SOURCE") == "true")
            {
                Assert.NotNull(sdkMessage);
            }

            return sdkMessage ?? producer;
        }

        var producers = await Task.WhenAll(Send("one"), Send("two"));
        Assert.NotEqual(producers[0].TraceId, producers[1].TraceId);
        foreach (var subscription in new[] { "first", "second" })
        {
            await using var receiver = client.CreateReceiver("events", subscription);
            foreach (var _ in producers)
            {
                var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(received);
                Assert.Equal(Private, received.ApplicationProperties["custom"]);
                var producer = producers[received.Body.ToString() == "one" ? 0 : 1];
                Assert.Equal(producer.Id, received.ApplicationProperties["Diagnostic-Id"]);
                await receiver.CompleteMessageAsync(received);
            }
        }

        await stopped.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var broker = spans.Where(span => span.Source.Name == Telemetry.SourceName).ToArray();
        Assert.Equal(10, broker.Length);
        foreach (var producer in producers)
        {
            var trace = broker.Where(span => span.TraceId == producer.TraceId).ToArray();
            Assert.Single(trace, span => span.OperationName == "servicebuslite.publish");
            Assert.Equal(2, trace.Count(span => span.OperationName == "servicebuslite.receive"));
            Assert.Equal(2, trace.Count(span => span.OperationName == "servicebuslite.settlement"));
            Assert.All(trace, span => Assert.Equal(producer.SpanId, span.ParentSpanId));
        }
        Assert.All(broker, AssertRedacted);
    }

    [Fact]
    public async Task Reviewed_recovery_traces_only_the_confirmed_publish_with_the_original_parent()
    {
        var port = FreePort();
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", AmqpHost.DefaultQueueXml)));
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var client = Client(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new ServiceBusMessage(Private) { ApplicationProperties = { ["traceparent"] = First } });
        var delivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(delivery);
        await receiver.DeadLetterMessageAsync(delivery);

        var reader = new NativeReader(host, store, TimeProvider.System, configFile: null);
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var session = ((IMessageRemoval)reader).CreateRemovalSession();
        var spans = new ConcurrentQueue<Activity>();
        using var listener = Listen(spans);
        var review = session.PreviewRedrive(new(queue, Subqueue.DeadLetter, [1]), default);
        Assert.Empty(spans);
        var results = session.Redrive(new(review.ReviewId, queue, Subqueue.DeadLetter, queue.Name), default);
        Assert.Equal(RedriveOutcome.Committed, Assert.Single(results).Outcome);
        var publish = Assert.Single(spans);
        Assert.Equal("servicebuslite.publish", publish.OperationName);
        Assert.Equal(First, publish.ParentId);
        Assert.Equal("success", publish.GetTagItem("servicebuslite.outcome"));
        AssertRedacted(publish);
    }

    [Fact]
    public async Task Mixed_batch_links_only_distinct_valid_parents_and_preserves_each_message()
    {
        var spans = new ConcurrentQueue<Activity>();
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var client = Client(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        using var batch = await sender.CreateMessageBatchAsync();
        var inputs = new (object? TraceParent, object? DiagnosticId, string? Expected)[]
        {
            (First, Second, First),
            (Private, Second, Second),
            (null, First, First),
            (First.Replace('-', ':'), null, null),
            ("00-00000000000000000000000000000000-1111111111111111-01", null, null),
            (null, "00-11111111111111111111111111111111-0000000000000000-01", null),
            (First + Private, null, null),
            (42, Private, null),
            (null, null, null)
        };
        var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = Listen(spans, expectedBrokerSpans: 1 + inputs.Length * 2, stopped: stopped);
        foreach (var (traceParent, diagnosticId, _) in inputs)
        {
            var message = new ServiceBusMessage(Private);
            if (traceParent is not null)
            {
                message.ApplicationProperties["traceparent"] = traceParent;
            }

            if (diagnosticId is not null)
            {
                message.ApplicationProperties["Diagnostic-Id"] = diagnosticId;
            }

            message.ApplicationProperties["tracestate"] = "vendor=" + Private;
            Assert.True(batch.TryAddMessage(message));
        }
        await sender.SendMessagesAsync(batch);
        foreach (var (traceParent, diagnosticId, _) in inputs)
        {
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(received);
            Assert.Equal(traceParent, received.ApplicationProperties.GetValueOrDefault("traceparent"));
            Assert.Equal(diagnosticId, received.ApplicationProperties.GetValueOrDefault("Diagnostic-Id"));
            Assert.Equal("vendor=" + Private, received.ApplicationProperties["tracestate"]);
            await receiver.CompleteMessageAsync(received);
        }
        // AMQP acknowledgements can reach the SDK before ActivityStopped runs.
        await stopped.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var publish = Assert.Single(spans, span => span.OperationName == "servicebuslite.publish");
        Assert.Null(publish.ParentId);
        Assert.True(ActivityContext.TryParse(First, null, isRemote: true, out var first));
        Assert.True(ActivityContext.TryParse(Second, null, isRemote: true, out var second));
        Assert.Equal([first, second], publish.Links.Select(link => link.Context));
        foreach (var name in new[] { "servicebuslite.receive", "servicebuslite.settlement" })
        {
            Assert.Equal(inputs.Select(input => input.Expected),
                spans.Where(span => span.OperationName == name).Select(span => span.ParentId));
        }

        Assert.All(spans, AssertRedacted);
    }

    [Fact]
    public void Disabled_failed_and_partially_traced_operations_preserve_the_ambient_activity()
    {
        using var ambient = new Activity("incoming").AddBaggage("secret", Private).Start();
        Assert.Null(Telemetry.StartOperation("publish", deferTrace: true));
        var spans = new ConcurrentQueue<Activity>();
        using var listener = Listen(spans);
        using (Telemetry.StartOperation("publish", deferTrace: true)) { }
        Assert.Same(ambient, Activity.Current);
        var failure = Assert.Single(spans);
        Assert.Null(failure.ParentId);
        Assert.Equal(ActivityStatusCode.Error, failure.Status);
        AssertRedacted(failure);

        var traced = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            ApplicationProperties = new Dictionary<string, object?> { ["traceparent"] = First }
        }));
        var missing = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(new AmqpMessageContent()));
        IReadOnlyList<IReadOnlyDictionary<string, object?>?> traceBatch =
            [traced.ApplicationProperties, missing.ApplicationProperties];
        using (var operation = Telemetry.StartOperation("publish", deferTrace: true))
        {
            Assert.NotNull(operation);
            operation.StartTrace(batch: traceBatch);
            Assert.Same(ambient, Activity.Current);
            operation.Succeed();
        }
        Assert.Same(ambient, Activity.Current);
        var batch = spans.Last();
        Assert.Null(batch.ParentId);
        Assert.Equal(ActivityContext.Parse(First, null).TraceId, Assert.Single(batch.Links).Context.TraceId);
        AssertRedacted(batch);
    }

    private static void AssertRedacted(Activity span)
    {
        Assert.Null(span.TraceStateString);
        Assert.Empty(span.Baggage);
        Assert.Empty(span.Events);
        Assert.All(span.Links, link => Assert.Null(link.Tags));
        Assert.Equal(["servicebuslite.operation", "servicebuslite.outcome"],
            span.TagObjects.Select(tag => tag.Key).Order());
        Assert.DoesNotContain(span.TagObjects, tag => tag.Value?.ToString()?.Contains(Private) == true);
    }

    private static ActivityListener Listen(ConcurrentQueue<Activity> spans, bool sdk = false,
        int expectedBrokerSpans = 0, TaskCompletionSource? stopped = null)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == Telemetry.SourceName
                || sdk && source.Name == "Azure.Messaging.ServiceBus.Message",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = span =>
            {
                spans.Enqueue(span);
                if (span.Source.Name == Telemetry.SourceName && Interlocked.Decrement(ref expectedBrokerSpans) == 0)
                {
                    stopped?.TrySetResult();
                }
            }
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private static ServiceBusClient Client(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={Private};UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
