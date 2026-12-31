using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.AzureServiceBus;
using Wolverine.ErrorHandling;

var mode = args.ElementAtOrDefault(0) ?? "flow";
var id = args.ElementAtOrDefault(1) ?? Guid.NewGuid().ToString("N");
if (mode is not ("flow" or "send" or "receive"))
    throw new ArgumentException("Usage: WolverineSample [flow|send|receive] [order-id]");
if (mode != "flow" && args.ElementAtOrDefault(1) is null)
    throw new ArgumentException("The send and receive modes require the same order ID.");
var amqpPort = Port("SBL_AMQP_PORT", 5672);
var adminPort = Port("SBL_ADMIN_PORT", 5300);
if (amqpPort == adminPort)
    throw new ArgumentException("AMQP and administration ports must differ.");
if (
    (Environment.GetEnvironmentVariable("SBL_AMQP_PORT") is null)
    != (Environment.GetEnvironmentVariable("SBL_ADMIN_PORT") is null)
)
    throw new ArgumentException("Set both SBL_AMQP_PORT and SBL_ADMIN_PORT or neither.");

OrderHandler.ExpectedId = id;
var builder = Host.CreateApplicationBuilder();
builder.UseWolverine(options =>
{
    if (Environment.GetEnvironmentVariable("SBL_AMQP_PORT") is null)
        options.UseAzureServiceBusEmulator().AutoProvision();
    else
        options
            .UseAzureServiceBusEmulator(Connection(amqpPort), Connection(adminPort))
            .AutoProvision();

    if (mode != "send")
    {
        options
            .ListenToAzureServiceBusQueue("wolverine-orders")
            .BufferedInMemory()
            .ConfigureDeadLetterQueue("wolverine-order-errors");
        options.ListenToAzureServiceBusSubscription("billing").FromTopic("wolverine-order-events");
        options.ListenToAzureServiceBusSubscription("shipping").FromTopic("wolverine-order-events");
    }
    options.OnException<TransientOrderException>().RetryOnce();
    options.OnException<TerminalOrderException>().MoveToErrorQueue();
    options.PublishMessage<OrderSubmitted>().ToAzureServiceBusTopic("wolverine-order-events");
});
using var host = builder.Build();
await host.StartAsync();
var orders = host
    .Services.GetRequiredService<IMessageBus>()
    .EndpointFor(new Uri("asb://queue/wolverine-orders"));
if (mode != "send")
{
    var admin = new ServiceBusAdministrationClient(Connection(adminPort));
    if (
        !(await admin.QueueExistsAsync("wolverine-orders")).Value
        || !(await admin.TopicExistsAsync("wolverine-order-events")).Value
        || !(await admin.SubscriptionExistsAsync("wolverine-order-events", "billing")).Value
        || !(await admin.SubscriptionExistsAsync("wolverine-order-events", "shipping")).Value
    )
        throw new InvalidOperationException("A provisioned entity is missing.");
    Console.WriteLine("PROVISIONED queue topic billing shipping");
}
if (mode != "receive")
    await orders.SendAsync(new SubmitOrder(id));
if (mode == "send")
    await WaitForMessage(amqpPort, "wolverine-orders", id);
if (mode != "send")
{
    await OrderEventsHandler.Completed.Task.WaitAsync(TimeSpan.FromSeconds(30));
    await Task.Delay(TimeSpan.FromSeconds(2));
    var received = OrderEventsHandler.Deliveries.ToArray();
    var listeners = received.Select(x => x.Listener).ToHashSet();
    if (
        received.Length != 2
        || received.Any(x => x.Id != id)
        || !listeners.SetEquals([
            "asb://topic/wolverine-order-events/billing",
            "asb://topic/wolverine-order-events/shipping",
        ])
        || OrderHandler.Count != 1
    )
        throw new InvalidOperationException(
            $"Unexpected event deliveries for {id}: {string.Join(", ", received)}"
        );
    if (OrderHandler.Attempts != 2)
        throw new InvalidOperationException("Expected exactly one retry.");
    if (mode == "flow")
    {
        Console.WriteLine($"FAIL SEND {id}");
        await orders.SendAsync(new FailOrder(id));
        await WaitForMessage(amqpPort, "wolverine-order-errors", id);
        Console.WriteLine($"ERROR DESTINATION wolverine-order-errors {id}");
        var reply = await orders.InvokeAsync<OrderReply>(
            new OrderQuery(id),
            timeout: TimeSpan.FromSeconds(30)
        );
        if (reply.OrderId != id)
            throw new InvalidOperationException("Incorrect request/reply correlation.");
        Console.WriteLine($"REQUEST REPLY OK {id}");
        var due = DateTimeOffset.FromUnixTimeMilliseconds(
            DateTimeOffset.UtcNow.AddSeconds(4).ToUnixTimeMilliseconds()
        );
        await orders.SendAsync(
            new ScheduledOrder(id, due),
            new DeliveryOptions { ScheduledTime = due }
        );
        var scheduled = await ScheduledOrderHandler.Completed.Task.WaitAsync(
            TimeSpan.FromSeconds(30)
        );
        if (scheduled != id)
            throw new InvalidOperationException("Incorrect scheduled message correlation.");
        Console.WriteLine($"SCHEDULED OK {id}");
    }
    Console.WriteLine($"FLOW OK {id}");
}
await host.StopAsync();
if (mode == "send")
{
    await WaitForMessage(amqpPort, "wolverine-orders", id);
    Console.WriteLine($"PENDING {id}");
}

static async Task WaitForMessage(int port, string queue, string id)
{
    var expected = System.Text.Json.JsonSerializer.Serialize(id);
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
    while (!timeout.IsCancellationRequested)
    {
        try
        {
            await using var client = new ServiceBusClient(Connection(port));
            await using var receiver = client.CreateReceiver(queue);
            while (!timeout.IsCancellationRequested)
            {
                long fromSequenceNumber = 0;
                while (!timeout.IsCancellationRequested)
                {
                    var messages = await receiver.PeekMessagesAsync(
                        maxMessages: 20,
                        fromSequenceNumber: fromSequenceNumber,
                        cancellationToken: timeout.Token
                    );
                    if (messages.Count == 0)
                        break;
                    foreach (var message in messages)
                    {
                        if (message.Body.ToString().Contains(expected, StringComparison.Ordinal))
                            return;
                    }
                    fromSequenceNumber = messages[^1].SequenceNumber + 1;
                }
                await Task.Delay(200, timeout.Token);
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            break;
        }
        catch (Exception ex)
            when (
                !timeout.IsCancellationRequested
                && (
                    ex is ServiceBusException { IsTransient: true }
                    || ex is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound }
                    || ex is IOException
                    || ex is System.Net.Sockets.SocketException
                )
            )
        {
            try
            {
                await Task.Delay(200, timeout.Token);
            }
            catch (OperationCanceledException) when (timeout.IsCancellationRequested)
            {
                break;
            }
        }
    }
    Console.WriteLine($"WAIT TIMEOUT {queue} {id}");
    throw new TimeoutException($"Message {id} not found in {queue}.");
}

static int Port(string name, int fallback)
{
    var value = Environment.GetEnvironmentVariable(name);
    if (value is null)
        return fallback;
    if (!int.TryParse(value, out var port) || port is < 1 or > 65535)
        throw new ArgumentException($"Invalid port in {name}.");
    return port;
}
static string Connection(int port) =>
    $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

public record SubmitOrder(string OrderId);

public record OrderSubmitted(string OrderId);

public record FailOrder(string OrderId);

public record OrderQuery(string OrderId);

public record OrderReply(string OrderId);

public record ScheduledOrder(string OrderId, DateTimeOffset Due);

public static class OrderQueryHandler
{
    public static OrderReply Handle(OrderQuery query, Envelope envelope)
    {
        if (envelope.Listener?.Address.ToString() != "asb://queue/wolverine-orders")
            throw new InvalidOperationException("Request was not received from the queue.");
        Console.WriteLine($"QUERY HANDLED {query.OrderId}");
        return new OrderReply(query.OrderId);
    }
}

public static class ScheduledOrderHandler
{
    public static readonly TaskCompletionSource<string> Completed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    public static void Handle(ScheduledOrder order, Envelope envelope)
    {
        var dueUtc = DateTimeOffset.FromUnixTimeMilliseconds(order.Due.ToUnixTimeMilliseconds());
        if (
            envelope.Listener?.Address.ToString() != "asb://queue/wolverine-orders"
            || DateTimeOffset.UtcNow < dueUtc
        )
            Completed.TrySetException(
                new InvalidOperationException(
                    "Scheduled message was early or did not use the queue."
                )
            );
        else
            Completed.TrySetResult(order.OrderId);
    }
}

public class TransientOrderException : Exception;

public class TerminalOrderException : Exception;

public static class FailureHandler
{
    public static void Handle(FailOrder order, Envelope envelope)
    {
        if (
            order.OrderId != OrderHandler.ExpectedId
            || envelope.Listener?.Address.ToString() != "asb://queue/wolverine-orders"
        )
            throw new InvalidOperationException("Unexpected failed order or listener.");
        Console.WriteLine($"FAIL HANDLED {order.OrderId}");
        throw new TerminalOrderException();
    }
}

public static class OrderHandler
{
    public static string ExpectedId = "";
    public static int Count;
    public static int Attempts;

    public static async Task Handle(SubmitOrder order, Envelope envelope, IMessageBus bus)
    {
        if (
            order.OrderId != ExpectedId
            || envelope.Listener?.Address.ToString() != "asb://queue/wolverine-orders"
        )
            throw new InvalidOperationException("Unexpected order or listener.");
        if (Interlocked.Increment(ref Attempts) == 1)
            throw new TransientOrderException();
        Interlocked.Increment(ref Count);
        Console.WriteLine($"ORDER HANDLED {order.OrderId}");
        await bus.EndpointFor(new Uri("asb://topic/wolverine-order-events"))
            .SendAsync(new OrderSubmitted(order.OrderId));
    }
}

public static class OrderEventsHandler
{
    public static readonly ConcurrentBag<(string Id, string Listener)> Deliveries = [];
    public static readonly TaskCompletionSource Completed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    public static void Handle(OrderSubmitted order, Envelope envelope)
    {
        var listener = envelope.Listener?.Address.ToString() ?? "null";
        Console.WriteLine($"EVENT HANDLED {order.OrderId} {listener}");
        Deliveries.Add((order.OrderId, listener));
        if (Deliveries.Count >= 2)
            Completed.TrySetResult();
    }
}
