#:package Azure.Messaging.ServiceBus@7.21.0
#:property PublishAot=false
using System.Diagnostics.Tracing;
using System.Text.RegularExpressions;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;

var key = Environment.GetEnvironmentVariable("SERVICEBUS_TRACE_KEY");
if (string.IsNullOrWhiteSpace(key) || key.Contains(';') || key.Any(char.IsControl))
{
    Console.Error.WriteLine("Set SERVICEBUS_TRACE_KEY to the local emulator's development key, not a connection string.");
    return 1;
}

using var events = new SdkEvents();
AmqpTrace.Provider = new LinkTrace();
AmqpTrace.FrameLogger = TraceFrame;

var queue = $"sdk-trace-{Guid.NewGuid():N}";
var adminOptions = new ServiceBusAdministrationClientOptions();
adminOptions.Diagnostics.IsLoggingContentEnabled = false;
adminOptions.Retry.MaxRetries = 0;
adminOptions.Retry.NetworkTimeout = TimeSpan.FromSeconds(5);
ServiceBusAdministrationClient? admin = null;
using var run = new CancellationTokenSource();
var ct = run.Token;
void Cancel(object? sender, ConsoleCancelEventArgs args)
{
    args.Cancel = true;
    run.Cancel();
}
Console.CancelKeyPress += Cancel;

var createAttempted = false;
var stage = "readiness";
try
{
    admin = new ServiceBusAdministrationClient(ConnectionString(5300), adminOptions);
    // A read-only SDK check waits for HTTP administration without logging connection failures.
    events.Quiet = true;
    using (var readiness = CancellationTokenSource.CreateLinkedTokenSource(ct))
    {
        readiness.CancelAfter(TimeSpan.FromSeconds(60));
        while (true)
        {
            try
            {
                Require(!await admin.QueueExistsAsync(queue, readiness.Token));
                break;
            }
            catch (ServiceBusException ex) when (ex.IsTransient)
            {
                await Task.Delay(TimeSpan.FromSeconds(1), readiness.Token);
            }
            catch (RequestFailedException ex) when (ex.Status == 0)
            {
                await Task.Delay(TimeSpan.FromSeconds(1), readiness.Token);
            }
        }
    }
    events.Quiet = false;
    run.CancelAfter(TimeSpan.FromSeconds(45));

    Console.WriteLine(stage = "HTTP CreateQueue");
    // Clean up even if a create committed but its response was lost.
    createAttempted = true;
    await admin.CreateQueueAsync(new CreateQueueOptions(queue) { LockDuration = TimeSpan.FromSeconds(5) }, ct);
    Console.WriteLine(stage = "HTTP CreateQueue (duplicate)");
    await ExpectFailure(() => admin.CreateQueueAsync(queue, ct), ServiceBusFailureReason.MessagingEntityAlreadyExists);

    await using var client = new ServiceBusClient(ConnectionString(5672), new ServiceBusClientOptions
    {
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) }
    });
    await using var sender = client.CreateSender(queue);
    await using var receiver = client.CreateReceiver(queue);

    Console.WriteLine(stage = "AMQP SendMessage / PeekMessage / ReceiveMessage / AbandonMessage / CompleteMessage");
    await sender.SendMessageAsync(new ServiceBusMessage("synthetic") { MessageId = "round-trip" }, ct);
    Require((await receiver.PeekMessageAsync(cancellationToken: ct))?.MessageId == "round-trip");
    var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
    Require(first is { MessageId: "round-trip" });
    await receiver.AbandonMessageAsync(first!, cancellationToken: ct);
    var redelivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
    Require(redelivery is { MessageId: "round-trip" } && redelivery.DeliveryCount == first!.DeliveryCount + 1);
    await receiver.CompleteMessageAsync(redelivery!, ct);

    Console.WriteLine(stage = "AMQP ReceiveDeferredMessage (missing sequence)");
    await ExpectFailure(() => receiver.ReceiveDeferredMessageAsync(long.MaxValue, ct), ServiceBusFailureReason.MessageNotFound);

    Console.WriteLine(stage = "AMQP CompleteMessage (expired lock)");
    await sender.SendMessageAsync(new ServiceBusMessage("synthetic") { MessageId = "lock-expiry" }, ct);
    var expiring = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
    Require(expiring is { MessageId: "lock-expiry" });
    var untilExpired = expiring!.LockedUntil - DateTimeOffset.UtcNow + TimeSpan.FromSeconds(1);
    if (untilExpired > TimeSpan.Zero)
    {
        await Task.Delay(untilExpired, ct);
    }

    await ExpectFailure(() => receiver.CompleteMessageAsync(expiring, ct), ServiceBusFailureReason.MessageLockLost);

    Console.WriteLine(stage = "AMQP ReceiveMessage (missing entity)");
    await using var missingReceiver = client.CreateReceiver($"{queue}-missing");
    await ExpectFailure(() => missingReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct), ServiceBusFailureReason.MessagingEntityNotFound);
}
catch (Exception ex)
{
    Console.Error.WriteLine($"Probe failed at {stage} ({ex.GetType().Name}).");
    if (ex is ServiceBusException failure)
    {
        PrintFailure(failure);
    }

    return 1;
}
finally
{
    AmqpTrace.FrameLogger = null;
    if (createAttempted && admin is not null)
    {
        Console.WriteLine("HTTP DeleteQueue / GetQueue (after delete)");
        using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        try
        {
            try { await admin.DeleteQueueAsync(queue, cleanup.Token); }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
            await ExpectFailure(() => admin.GetQueueAsync(queue, cleanup.Token), ServiceBusFailureReason.MessagingEntityNotFound);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"Queue cleanup could not be verified ({ex.GetType().Name}).");
            Environment.ExitCode = 1;
        }
    }
    Console.CancelKeyPress -= Cancel;
}
return Environment.ExitCode;

string ConnectionString(int port) =>
    $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={key};UseDevelopmentEmulator=true;";

static void Require(bool observed)
{
    if (!observed)
    {
        throw new InvalidOperationException();
    }
}

static async Task ExpectFailure(Func<Task> call, ServiceBusFailureReason reason)
{
    try { await call(); }
    catch (ServiceBusException ex) when (ex.Reason == reason)
    {
        PrintFailure(ex);
        return;
    }
    throw new InvalidOperationException();
}

static void PrintFailure(ServiceBusException failure) =>
    Console.WriteLine($"  SDK ServiceBusException reason={failure.Reason} transient={failure.IsTransient}");

static void TraceFrame(string frame)
{
    var match = Regex.Match(frame, @"^\[[0-9A-F.]+ [0-9:.]+\] (SEND|RECV) FRM\([0-9A-F]+\|[0-9A-F]+ (transfer|disposition|detach)\(");
    if (!match.Success)
    {
        return;
    }

    var kind = match.Groups[2].Value;
    // Only emit matched literals, never the raw performative or a broker description.
    var state = Regex.Match(frame, @"\bstate:(accepted|modified|released|rejected)\(");
    var condition = Regex.Match(frame, @"\bcondition:(amqp:not-found|com\.microsoft:message-lock-lost)(?=[ ,)])");
    var details = new[] { state, condition }.Where(detail => detail.Success).Select(detail => " " + detail.Groups[1].Value);
    Console.WriteLine($"  AMQP {match.Groups[1].Value} {kind}{string.Concat(details)}");
}

internal sealed class LinkTrace : AmqpTrace
{
    public override void AmqpAttachLink(object connection, object session, object link, uint localHandle,
        uint remoteHandle, string linkName, string role, object source, object target)
    {
        foreach (var address in new[] { (source as Source)?.Address?.ToString(), (target as Target)?.Address?.ToString() })
        {
            if (address == "$cbs")
            {
                Console.WriteLine("  AMQP attach $cbs");
            }
            else if (address?.EndsWith("/$management", StringComparison.Ordinal) == true || address == "$management")
            {
                Console.WriteLine("  AMQP attach <entity>/$management");
            }
        }
    }
}

internal sealed class SdkEvents : EventListener
{
    public bool Quiet { get; set; }

    protected override void OnEventSourceCreated(EventSource source)
    {
        if (source.Name == "Azure-Messaging-ServiceBus")
        {
            EnableEvents(source, EventLevel.Verbose);
        }
        else if (source.Name == "Azure-Core")
        {
            EnableEvents(source, EventLevel.Informational);
        }
    }

    protected override void OnEventWritten(EventWrittenEventArgs data)
    {
        if (Quiet || data.EventId <= 0)
        {
            return;
        }

        if (data.EventSource.Name == "Azure-Messaging-ServiceBus")
        {
            Console.WriteLine($"  ServiceBus {data.EventName}");
        }
        else if (data.EventSource.Name == "Azure-Core" && data.Payload is { Count: > 1 } payload)
        {
            if (data.EventName == "Request" && payload[1] is string method && method is "PUT" or "GET" or "DELETE")
            {
                Console.WriteLine($"  HTTP {method} <queue>");
            }
            else if (data.EventName is "Response" or "ErrorResponse" && payload[1] is int status)
            {
                Console.WriteLine($"  HTTP {status}");
            }
        }
    }
}
