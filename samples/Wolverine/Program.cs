using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.AzureServiceBus;

var builder = Host.CreateApplicationBuilder();
builder.UseWolverine(options =>
{
    var amqp = Environment.GetEnvironmentVariable("SBL_AMQP_PORT");
    var admin = Environment.GetEnvironmentVariable("SBL_ADMIN_PORT");
    if (amqp is null && admin is null)
        options.UseAzureServiceBusEmulator().AutoProvision();
    else if (int.TryParse(amqp, out var amqpPort) && int.TryParse(admin, out var adminPort))
        options.UseAzureServiceBusEmulator(Connection(amqpPort), Connection(adminPort)).AutoProvision();
    else
        throw new InvalidOperationException("Set both SBL_AMQP_PORT and SBL_ADMIN_PORT to loopback ports.");

    options.ListenToAzureServiceBusQueue("wolverine-orders");
    options.ListenToAzureServiceBusSubscription("billing").FromTopic("wolverine-order-events");
    options.ListenToAzureServiceBusSubscription("shipping").FromTopic("wolverine-order-events");
    options.PublishMessage<OrderSubmitted>().ToAzureServiceBusTopic("wolverine-order-events");
});
using var host = builder.Build();
await host.StartAsync();
var bus = host.Services.GetRequiredService<IMessageBus>();
await bus.EndpointFor(new Uri("asb://queue/wolverine-orders"))
    .SendAsync(new SubmitOrder(Guid.NewGuid().ToString("N")));
await OrderEventsHandler.Completed.Task.WaitAsync(TimeSpan.FromSeconds(30));
await Task.Delay(TimeSpan.FromSeconds(2));
if (OrderEventsHandler.Count != 2) throw new InvalidOperationException($"Expected exactly two event deliveries, got {OrderEventsHandler.Count}.");
await host.StopAsync();

static string Connection(int port) => $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

public record SubmitOrder(string OrderId);
public record OrderSubmitted(string OrderId);
public static class OrderHandler
{
    public static async Task Handle(SubmitOrder order, IMessageBus bus)
    {
        Console.WriteLine($"ORDER HANDLED {order.OrderId}");
        await bus.EndpointFor(new Uri("asb://topic/wolverine-order-events"))
            .SendAsync(new OrderSubmitted(order.OrderId));
    }
}
public static class OrderEventsHandler
{
    public static int Count;
    public static readonly TaskCompletionSource Completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public static void Handle(OrderSubmitted order)
    {
        Console.WriteLine($"EVENT HANDLED {order.OrderId}");
        if (Interlocked.Increment(ref Count) >= 2) Completed.TrySetResult();
    }
}
