using System.Threading.Channels;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using MassTransit;
using MassTransitProbe;

const string defaultAmqpPort = "15671";
const string defaultAdminPort = "15301";
var mode = "scenario";
var amqpPort = int.Parse(defaultAmqpPort, System.Globalization.CultureInfo.InvariantCulture);
var adminPort = int.Parse(defaultAdminPort, System.Globalization.CultureInfo.InvariantCulture);
var httpsAdmin = false;

for (var index = 0; index < args.Length; index++)
{
    switch (args[index])
    {
        case "--mode" when index + 1 < args.Length:
            mode = args[++index];
            break;
        case "--amqp-port" when index + 1 < args.Length:
            amqpPort = ParsePort(args[++index], "--amqp-port");
            break;
        case "--admin-port" when index + 1 < args.Length:
            adminPort = ParsePort(args[++index], "--admin-port");
            break;
        case "--https-admin":
            httpsAdmin = true;
            break;
        default:
            Console.Error.WriteLine("Usage: MassTransitProbe [--mode scenario|blockers|persistence-send|persistence-receive] [--amqp-port 15671] [--admin-port 15301] [--https-admin]");
            return 2;
    }
}

if (amqpPort == adminPort)
{
    Console.Error.WriteLine("AMQP and administration ports must differ.");
    return 2;
}

try
{
    if (mode == "scenario")
    {
        await RunScenarioAsync(amqpPort, adminPort, httpsAdmin);
        return 0;
    }

    if (mode == "blockers")
    {
        await RunBlockersAsync(amqpPort, adminPort, httpsAdmin);
        return 0;
    }

    if (mode is "persistence-send" or "persistence-receive")
    {
        await PersistenceProbe.RunAsync(mode, amqpPort, adminPort);
        return 0;
    }

    Console.Error.WriteLine($"Unknown mode: {mode}");
    return 2;
}
catch (Exception exception)
{
    var detail = exception is InvalidOperationException or TimeoutException
        ? $" ({exception.Message.Split('\n')[0]})"
        : "";
    Console.Error.WriteLine($"MassTransit probe failed: {DescribeFailure(exception)}{detail}");
    if (Environment.GetEnvironmentVariable("MASSTRANSIT_PROBE_DEBUG") == "1")
    {
        Console.Error.WriteLine(exception);
    }

    return 1;
}

static int ParsePort(string value, string option) =>
    ushort.TryParse(value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var port) && port != 0
        ? port
        : throw new ArgumentException($"{option} must be 1..65535.");

static string ConnectionString(int port) =>
    $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

static string AdminConnectionString(int port, bool httpsAdmin) =>
    httpsAdmin
        ? $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;"
        : ConnectionString(port);

static async Task RunScenarioAsync(int amqpPort, int adminPort, bool httpsAdmin)
{
    var amqpConnectionString = ConnectionString(amqpPort);
    var adminConnectionString = AdminConnectionString(adminPort, httpsAdmin);
    var admin = new ServiceBusAdministrationClient(adminConnectionString);
    const string queueName = "mt-queue";
    const string subscriptionName = "mt-west";
    const string topicName = "MassTransitProbe_PublishMessage";
    const string ruleName = "west-only";
    const string busQueueName = "mt-bus";
    const string sdkForwardTopic = "mt-sdk-forward-topic";
    const string sdkForwardSubscription = "mt-sdk-forward-sub";
    const string sdkForwardTarget = "mt-sdk-forward-target";
    const string sdkForwardSource = "mt-sdk-forward-source";

    async Task<(IBusControl Bus, ServiceBusClient Client)> StartBusAsync()
    {
        var client = new ServiceBusClient(amqpConnectionString);
        var bus = Bus.Factory.CreateUsingAzureServiceBus(cfg =>
        {
            // MassTransit 8.5.13 sends administration HTTP to the same endpoint as AMQP
            // when Host(connectionString) is used. Supply separate SDK clients instead.
            cfg.Host(new Uri("sb://localhost/"), client, admin);

            // servicebus-lite rejects '/' in entity names; MassTransit defaults to '/'.
            cfg.SetNamespaceSeparatorTo("_");

            // Keep the lazily created bus reply queue stable across immediate restarts.
            cfg.OverrideDefaultBusEndpointQueueName(busQueueName);

            cfg.ReceiveEndpoint(queueName, endpoint =>
            {
                endpoint.Consumer<QueueConsumer>();
                endpoint.Consumer<QueryConsumer>();
                endpoint.Consumer<RetryConsumer>();
                endpoint.Consumer<FailConsumer>();
                endpoint.UseMessageRetry(retry => retry.Immediate(2));
            });

            // A subscription endpoint consumes directly from the topic subscription
            // and provisions a named SQL rule.
            cfg.SubscriptionEndpoint<PublishMessage>(subscriptionName, endpoint =>
            {
                endpoint.Rule = new CreateRuleOptions(ruleName, new SqlRuleFilter("region = 'west'"));
                endpoint.Consumer<PublishConsumer>();
            });
        });

        await bus.StartAsync(TimeSpan.FromSeconds(30));
        await WaitForHealthyAsync(bus, TimeSpan.FromSeconds(5));
        return (bus, client);
    }

    async Task EnsureSdkForwardingTopologyAsync()
    {
        if (!await admin.QueueExistsAsync(sdkForwardTarget))
        {
            await admin.CreateQueueAsync(sdkForwardTarget);
        }

        if (!await admin.TopicExistsAsync(sdkForwardTopic))
        {
            await admin.CreateTopicAsync(sdkForwardTopic);
        }

        if (!await admin.SubscriptionExistsAsync(sdkForwardTopic, sdkForwardSubscription))
        {
            await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(sdkForwardTopic, sdkForwardSubscription)
            {
                ForwardTo = sdkForwardTarget
            });
        }

        if (!await admin.QueueExistsAsync(sdkForwardSource))
        {
            await admin.CreateQueueAsync(new CreateQueueOptions(sdkForwardSource)
            {
                ForwardTo = sdkForwardTarget
            });
        }
    }

    async Task ExerciseSdkForwardingAsync(ServiceBusClient client)
    {
        await using (var sender = client.CreateSender(sdkForwardTopic))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("sdk-topic-forward")
            {
                ApplicationProperties = { ["region"] = "west" }
            });
        }

        await using (var receiver = client.CreateReceiver(sdkForwardTarget))
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(15))
                ?? throw new InvalidOperationException("Subscription ForwardTo did not deliver to the target queue.");
            if (message.Body.ToString() != "sdk-topic-forward")
            {
                throw new InvalidOperationException("Forwarded subscription message body was unexpected.");
            }

            await receiver.CompleteMessageAsync(message);
        }

        await using (var sourceReceiver = client.CreateReceiver(sdkForwardTopic, sdkForwardSubscription))
        {
            if (await sourceReceiver.PeekMessageAsync() is not null)
            {
                throw new InvalidOperationException("Forwarded subscription message was retained in the source.");
            }
        }

        await using (var sender = client.CreateSender(sdkForwardSource))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("sdk-queue-forward"));
        }

        await using (var receiver = client.CreateReceiver(sdkForwardTarget))
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(15))
                ?? throw new InvalidOperationException("Queue ForwardTo did not deliver to the target queue.");
            if (message.Body.ToString() != "sdk-queue-forward")
            {
                throw new InvalidOperationException("Forwarded queue message body was unexpected.");
            }

            await receiver.CompleteMessageAsync(message);
        }

        Console.WriteLine("Standalone SDK ForwardTo forwarding (subscription and queue): OK");
    }

    async Task<TopologySnapshot> SnapshotAsync()
    {
        var queues = new List<string>();
        await foreach (var queue in admin.GetQueuesAsync())
        {
            queues.Add(queue.Name);
        }

        var topics = new List<string>();
        var subscriptions = new List<string>();
        var rules = new List<string>();
        await foreach (var topic in admin.GetTopicsAsync())
        {
            topics.Add(topic.Name);
            await foreach (var subscription in admin.GetSubscriptionsAsync(topic.Name))
            {
                subscriptions.Add($"{topic.Name}/{subscription.SubscriptionName}");
                await foreach (var rule in admin.GetRulesAsync(topic.Name, subscription.SubscriptionName))
                {
                    rules.Add($"{topic.Name}/{subscription.SubscriptionName}/{rule.Name}:{rule.Filter}");
                }
            }
        }

        queues.Sort(StringComparer.Ordinal);
        topics.Sort(StringComparer.Ordinal);
        subscriptions.Sort(StringComparer.Ordinal);
        rules.Sort(StringComparer.Ordinal);
        return new TopologySnapshot(queues, topics, subscriptions, rules);
    }

    await using var sdkClient = new ServiceBusClient(amqpConnectionString);
    await EnsureSdkForwardingTopologyAsync();
    await ExerciseSdkForwardingAsync(sdkClient);

    var (bus, client) = await StartBusAsync();
    Console.WriteLine("MassTransit bus readiness: Healthy");

    var queue = (await admin.GetQueueAsync(queueName)).Value;
    var topic = (await admin.GetTopicAsync(topicName)).Value;
    var subscription = (await admin.GetSubscriptionAsync(topicName, subscriptionName)).Value;
    var rule = await admin.GetRulesAsync(topicName, subscriptionName).FirstOrDefaultAsync(r => r.Name == ruleName)
        ?? throw new InvalidOperationException("The SQL rule was not provisioned.");
    if (rule.Filter is not SqlRuleFilter sql || sql.SqlExpression != "region = 'west'")
    {
        throw new InvalidOperationException("The provisioned rule does not contain the expected SQL filter.");
    }

    var queueSubscription = (await admin.GetSubscriptionAsync("MassTransitProbe_QueueMessage", queueName)).Value;
    if (!queueSubscription.ForwardTo.Contains(queueName, StringComparison.OrdinalIgnoreCase))
    {
        throw new InvalidOperationException("MassTransit queue subscription was not bound with ForwardTo.");
    }

    Console.WriteLine($"Topology provisioned: queue={queue.Name}, topic={topic.Name}, subscription={subscription.SubscriptionName}, rule={rule.Name}");
    Console.WriteLine($"Default consume topology: topic subscription forwards to {queueSubscription.ForwardTo}");

    var sendEndpoint = await bus.GetSendEndpoint(new Uri($"queue:{queueName}"));
    await sendEndpoint.Send(new QueueMessage("queue-send"));
    var queued = await ReadAsync(QueueConsumer.Received.Reader, TimeSpan.FromSeconds(15));
    if (queued.Text != "queue-send")
    {
        throw new InvalidOperationException("Unexpected queue message body.");
    }

    Console.WriteLine("Queue send/consume: OK");

    RetryConsumer.Reset();
    await sendEndpoint.Send(new RetryMessage("retry-once"));
    var retried = await ReadAsync(RetryConsumer.Received.Reader, TimeSpan.FromSeconds(15));
    if (RetryConsumer.Attempts != 3 || retried.Text != "retry-once")
    {
        throw new InvalidOperationException($"Expected 3 retry attempts, observed {RetryConsumer.Attempts}.");
    }

    Console.WriteLine("Retry policy: OK (3 attempts)");

    FailConsumer.Reset();
    await sendEndpoint.Send(new FailMessage("error-routing"));
    var failureDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
    while (FailConsumer.Attempts < 3 && DateTime.UtcNow < failureDeadline)
    {
        await Task.Delay(100);
    }

    if (FailConsumer.Attempts != 3)
    {
        throw new InvalidOperationException($"Expected 3 failed attempts, observed {FailConsumer.Attempts}.");
    }

    var errorQueueName = $"{queueName}_error";
    while (!await admin.QueueExistsAsync(errorQueueName) && DateTime.UtcNow < failureDeadline)
    {
        await Task.Delay(100);
    }

    if (!await admin.QueueExistsAsync(errorQueueName))
    {
        throw new InvalidOperationException("MassTransit did not provision the error queue.");
    }

    await using (var errorReceiver = sdkClient.CreateReceiver(errorQueueName))
    {
        var errorMessage = await errorReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(15))
            ?? throw new InvalidOperationException("Fault/error routing did not move the message to the error queue.");
        if (!errorMessage.Body.ToString().Contains("error-routing", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Error queue message had an unexpected body.");
        }

        await errorReceiver.CompleteMessageAsync(errorMessage);
    }
    await Task.Delay(500);
    if (FailConsumer.Attempts != 3)
    {
        throw new InvalidOperationException($"Failed message was redelivered after error routing: {FailConsumer.Attempts} attempts.");
    }

    Console.WriteLine($"Fault/error routing: OK (3 attempts, message in {errorQueueName})");

    await bus.Publish(new PublishMessage("east", 1), context => context.Headers.Set("region", "east"));
    using (var wait = new CancellationTokenSource(TimeSpan.FromMilliseconds(750)))
    {
        try
        {
            var unexpected = await PublishConsumer.Received.Reader.ReadAsync(wait.Token);
            throw new InvalidOperationException($"SQL filter delivered a non-matching message: {unexpected.Region}");
        }
        catch (OperationCanceledException)
        {
            // Expected: the rule filters out region = 'east'.
        }
    }

    await bus.Publish(new PublishMessage("west", 42), context => context.Headers.Set("region", "west"));
    var published = await ReadAsync(PublishConsumer.Received.Reader, TimeSpan.FromSeconds(15));
    if (published.Region != "west" || published.Amount != 42)
    {
        throw new InvalidOperationException("Unexpected published message.");
    }

    Console.WriteLine("Publish/consume with SQL rule: OK");

    var requestClient = bus.CreateRequestClient<QueryMessage>(new Uri($"queue:{queueName}"));
    var response = await requestClient.GetResponse<QueryResponse>(
        new QueryMessage("abc"),
        timeout: RequestTimeout.After(s: 15));
    if (response.Message.Value != "reply-abc")
    {
        throw new InvalidOperationException("Unexpected request response.");
    }

    Console.WriteLine("Request/response: OK");

    var beforeStop = await SnapshotAsync();
    await bus.StopAsync(TimeSpan.FromSeconds(20));
    await client.DisposeAsync();
    Console.WriteLine("Bus stopped; restarting against persisted topology");

    var (restartedBus, restartedClient) = await StartBusAsync();
    Console.WriteLine("MassTransit bus readiness after restart: Healthy");
    var afterRestart = await SnapshotAsync();
    if (!beforeStop.SameAs(afterRestart))
    {
        throw new InvalidOperationException(
            $"Topology changed across restart. Before: {beforeStop.Format()}; after: {afterRestart.Format()}");
    }
    Console.WriteLine("Topology restart check: OK (no duplicate entities)");

    await restartedBus.Publish(new PublishMessage("west", 99), context => context.Headers.Set("region", "west"));
    var afterRestartMessage = await ReadAsync(PublishConsumer.Received.Reader, TimeSpan.FromSeconds(15));
    if (afterRestartMessage.Amount != 99)
    {
        throw new InvalidOperationException("Message after restart had an unexpected payload.");
    }

    Console.WriteLine("Post-restart publish/consume: OK");

    await restartedBus.StopAsync(TimeSpan.FromSeconds(20));
    await restartedClient.DisposeAsync();
    Console.WriteLine("MassTransit scenario: OK");
}

static async Task RunBlockersAsync(int amqpPort, int adminPort, bool httpsAdmin)
{
    var amqpConnectionString = ConnectionString(amqpPort);
    var adminConnectionString = AdminConnectionString(adminPort, httpsAdmin);
    var admin = new ServiceBusAdministrationClient(adminConnectionString);

    // 1. Default MassTransit host connection-string configuration sends HTTP administration
    //    to the AMQP endpoint and never becomes ready.
    var hostBus = Bus.Factory.CreateUsingAzureServiceBus(cfg =>
    {
        cfg.Host(amqpConnectionString);
        cfg.SetNamespaceSeparatorTo("_");
        cfg.ReceiveEndpoint("blocker-host-queue", endpoint => endpoint.ConfigureConsumeTopology = false);
    });
    await ExpectStartFailureAsync("default host connection string admin port", hostBus);

    // 2. Default namespace separator '/' produces slash-containing topic names,
    //    which servicebus-lite rejects with HTTP 404.
    await using (var client = new ServiceBusClient(amqpConnectionString))
    {
        var slashBus = Bus.Factory.CreateUsingAzureServiceBus(cfg =>
        {
            cfg.Host(new Uri("sb://localhost/"), client, admin);
            cfg.SubscriptionEndpoint<BlockerEvent>("blocker-slash-subscription", endpoint =>
                endpoint.Consumer<BlockerEventConsumer>());
        });
        await ExpectStartFailureAsync("default slash namespace separator", slashBus, expectedStatus: 404);
    }

    // 3. The default receive endpoint copies AutoDeleteOnIdle=P427D onto its
    //    forwarding subscription. Verify that this supported configuration starts.
    await using (var client = new ServiceBusClient(amqpConnectionString))
    {
        var forwardingBus = Bus.Factory.CreateUsingAzureServiceBus(cfg =>
        {
            cfg.Host(new Uri("sb://localhost/"), client, admin);
            cfg.SetNamespaceSeparatorTo("_");
            cfg.ReceiveEndpoint("blocker-forward-queue", endpoint => endpoint.Consumer<BlockerEventConsumer>());
        });
        try
        {
            await forwardingBus.StartAsync(TimeSpan.FromSeconds(20));
            await WaitForHealthyAsync(forwardingBus, TimeSpan.FromSeconds(5));
            var subscription = (await admin.GetSubscriptionAsync("MassTransitProbe_BlockerEvent", "blocker-forward-queue")).Value;
            if (subscription.AutoDeleteOnIdle != TimeSpan.FromDays(427))
            {
                throw new InvalidOperationException("Default receive endpoint subscription AutoDeleteOnIdle was not preserved.");
            }
            Console.WriteLine("Default receive endpoint AutoDeleteOnIdle P427D: OK");
        }
        finally
        {
            await forwardingBus.StopAsync(TimeSpan.FromSeconds(5));
        }
    }

    // 4. Verify finite subscription AutoDeleteOnIdle through the SDK as well.
    using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(15));
    await admin.CreateTopicAsync("blocker-options-topic", cancellation.Token);
    var sdkSubscription = await admin.CreateSubscriptionAsync(
        new CreateSubscriptionOptions("blocker-options-topic", "autodelete-subscription")
        {
            AutoDeleteOnIdle = TimeSpan.FromDays(427)
        },
        cancellation.Token);
    if (sdkSubscription.Value.AutoDeleteOnIdle != TimeSpan.FromDays(427))
    {
        throw new InvalidOperationException("Subscription AutoDeleteOnIdle was not preserved.");
    }
    Console.WriteLine("SDK subscription AutoDeleteOnIdle P427D: OK");

    Console.WriteLine("MassTransit blockers: expected unsupported behavior reproduced");
}

static async Task WaitForHealthyAsync(IBusControl bus, TimeSpan timeout)
{
    var deadline = DateTime.UtcNow + timeout;
    while (true)
    {
        var health = bus.CheckHealth();
        if (health.Status == BusHealthStatus.Healthy)
        {
            return;
        }

        if (DateTime.UtcNow >= deadline)
        {
            throw new InvalidOperationException($"MassTransit reported {health.Status}: {health.Description}");
        }

        await Task.Delay(100);
    }
}

static async Task ExpectStartFailureAsync(string name, IBusControl bus, int? expectedStatus = null)
{
    try
    {
        try
        {
            await bus.StartAsync(TimeSpan.FromSeconds(20));
        }
        catch (Exception exception)
        {
            var status = FindHttpStatus(exception);
            if (expectedStatus is not null && status != expectedStatus)
            {
                throw new InvalidOperationException(
                    $"{name} failed with unexpected status {status?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "none"}: {DescribeFailure(exception)}");
            }

            Console.WriteLine($"blocker {name}: {DescribeFailure(exception)}");
            return;
        }

        throw new InvalidOperationException($"blocker {name}: unexpectedly started");
    }
    finally
    {
        try
        {
            await bus.StopAsync(TimeSpan.FromSeconds(5));
        }
        catch
        {
            // The bus never became ready in the expected failure path.
        }
    }
}

static int? FindHttpStatus(Exception exception)
{
    for (Exception? current = exception; current is not null; current = current.InnerException)
    {
        if (current is RequestFailedException failed)
        {
            return failed.Status;
        }
    }

    return null;
}

static string DescribeFailure(Exception exception)
{
    var parts = new List<string>();
    for (Exception? current = exception; current is not null && parts.Count < 8; current = current.InnerException)
    {
        var part = current.GetType().Name;
        if (current is RequestFailedException failed)
        {
            part += $"({failed.Status})";
        }
        else if (current is ServiceBusException serviceBus)
        {
            part += $"({serviceBus.Reason})";
        }
        else if (current is AggregateException aggregate)
        {
            part += $"({aggregate.InnerExceptions.Count})";
        }

        parts.Add(part);
    }

    return string.Join(" -> ", parts);
}

static async Task<T> ReadAsync<T>(ChannelReader<T> reader, TimeSpan timeout)
{
    using var cancellation = new CancellationTokenSource(timeout);
    try
    {
        return await reader.ReadAsync(cancellation.Token);
    }
    catch (OperationCanceledException)
    {
        throw new TimeoutException($"Timed out waiting for {typeof(T).Name}.");
    }
}

internal sealed record TopologySnapshot(List<string> Queues, List<string> Topics, List<string> Subscriptions, List<string> Rules)
{
    public bool SameAs(TopologySnapshot other) =>
        Queues.SequenceEqual(other.Queues) &&
        Topics.SequenceEqual(other.Topics) &&
        Subscriptions.SequenceEqual(other.Subscriptions) &&
        Rules.SequenceEqual(other.Rules);

    public string Format() =>
        $"queues=[{string.Join(",", Queues)}] topics=[{string.Join(",", Topics)}] " +
        $"subscriptions=[{string.Join(",", Subscriptions)}] rules=[{string.Join(",", Rules)}]";
}
