using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using MassTransit;
using MassTransitOrders;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

static bool TryPort(string name, string fallback, out ushort port)
{
    var value = Environment.GetEnvironmentVariable(name) ?? fallback;
    return ushort.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out port)
        && port != 0;
}

if (
    !TryPort("SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT", "15671", out var amqpPort)
    || !TryPort("SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT", "15301", out var adminPort)
    || amqpPort == adminPort
)
{
    Console.Error.WriteLine("AMQP and admin ports must be distinct numbers in the range 1..65535.");
    return 2;
}

static string Connection(ushort port) =>
    $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddSingleton(new ServiceBusClient(Connection(amqpPort)));
builder.Services.AddSingleton(new ServiceBusAdministrationClient(Connection(adminPort)));
builder.Services.AddSingleton<OrderEvidence>();
builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<OrderConsumer>();
    x.AddConsumer<BillingConsumer>();
    x.AddConsumer<ShippingConsumer>();
    x.AddServiceBusMessageScheduler();
    x.UsingAzureServiceBus(
        (context, cfg) =>
        {
            cfg.Host(
                new Uri("sb://localhost/"),
                context.GetRequiredService<ServiceBusClient>(),
                context.GetRequiredService<ServiceBusAdministrationClient>()
            );
            cfg.SetNamespaceSeparatorTo("_");
            cfg.OverrideDefaultBusEndpointQueueName("orders-bus");
            cfg.ReceiveEndpoint("orders", endpoint =>
            {
                endpoint.UseMessageRetry(retry => retry.Immediate(2));
                endpoint.ConfigureConsumer<OrderConsumer>(context);
            });
            cfg.SubscriptionEndpoint<OrderSubmitted>("billing", endpoint =>
                endpoint.ConfigureConsumer<BillingConsumer>(context)
            );
            cfg.SubscriptionEndpoint<OrderSubmitted>("shipping", endpoint =>
                endpoint.ConfigureConsumer<ShippingConsumer>(context)
            );
        }
    );
});
builder.Services.Configure<MassTransitHostOptions>(options => options.WaitUntilStarted = true);
builder.Services.AddHostedService<OrderRunner>();
using var host = builder.Build();
var result = host.Services.GetRequiredService<OrderEvidence>();
await host.RunAsync();
return result.Succeeded ? 0 : 1;

namespace MassTransitOrders
{
    public sealed record SubmitOrder(string Id, string Behavior);

    public sealed record OrderSubmitted(string Id);

    public sealed class OrderEvidence
    {
        public ConcurrentDictionary<string, int> Attempts { get; } = new();
        public Channel<string> Billing { get; } = Channel.CreateUnbounded<string>();
        public Channel<string> Shipping { get; } = Channel.CreateUnbounded<string>();
        public Channel<(string Id, DateTime Received)> ScheduledReceipts { get; } =
            Channel.CreateUnbounded<(string, DateTime)>();
        public bool Succeeded { get; set; }
    }

    public sealed class OrderConsumer(OrderEvidence evidence) : IConsumer<SubmitOrder>
    {
        public async Task Consume(ConsumeContext<SubmitOrder> context)
        {
            var received = DateTime.UtcNow;
            var order = context.Message;
            if (order.Behavior == "scheduled")
                await evidence.ScheduledReceipts.Writer.WriteAsync((order.Id, received));
            var attempt = evidence.Attempts.AddOrUpdate(order.Id, 1, (_, count) => count + 1);
            if (order.Behavior == "permanent" || (order.Behavior == "transient" && attempt < 3))
                throw new InvalidOperationException("Synthetic order failure");
            await context.Publish(new OrderSubmitted(order.Id));
        }
    }

    public sealed class BillingConsumer(OrderEvidence evidence) : IConsumer<OrderSubmitted>
    {
        public Task Consume(ConsumeContext<OrderSubmitted> context) =>
            evidence.Billing.Writer.WriteAsync(context.Message.Id).AsTask();
    }

    public sealed class ShippingConsumer(OrderEvidence evidence) : IConsumer<OrderSubmitted>
    {
        public Task Consume(ConsumeContext<OrderSubmitted> context) =>
            evidence.Shipping.Writer.WriteAsync(context.Message.Id).AsTask();
    }

    public sealed class OrderRunner(
        IBus bus,
        IServiceScopeFactory scopes,
        ServiceBusClient client,
        ServiceBusAdministrationClient admin,
        OrderEvidence evidence,
        IHostApplicationLifetime lifetime
    ) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            try
            {
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(45));
                var token = timeout.Token;
                var sender = await bus.GetSendEndpoint(new Uri("queue:orders"));
                var runId = Guid.NewGuid().ToString("N");
                var successId = $"{runId}-success";
                var retryId = $"{runId}-retry";
                var failureId = $"{runId}-failure";
                var scheduledId = $"{runId}-scheduled";
                foreach (
                    var order in new[]
                    {
                        new SubmitOrder(successId, "normal"),
                        new SubmitOrder(retryId, "transient"),
                        new SubmitOrder(failureId, "permanent"),
                    }
                )
                    await sender.Send(order, token);
                foreach (var channel in new[] { evidence.Billing, evidence.Shipping })
                {
                    var received = new HashSet<string>();
                    while (received.Count < 2)
                        received.Add(await channel.Reader.ReadAsync(token));
                    if (!received.SetEquals([successId, retryId]))
                        throw new InvalidOperationException("Unexpected order publication");
                }
                if (evidence.Attempts[successId] != 1 || evidence.Attempts[retryId] != 3)
                    throw new InvalidOperationException("Unexpected successful attempt counts");
                while (!await admin.QueueExistsAsync("orders_error", token))
                    await Task.Delay(100, token);
                await using var receiver = client.CreateReceiver("orders_error");
                var fault = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(20), token)
                    ?? throw new InvalidOperationException("Missing error message");
                using var envelope = JsonDocument.Parse(fault.Body);
                if (
                    !envelope.RootElement.TryGetProperty("message", out var message)
                    || !message.TryGetProperty("id", out var id)
                    || id.GetString() != failureId
                )
                {
                    await receiver.AbandonMessageAsync(fault, cancellationToken: token);
                    throw new InvalidOperationException(
                        "Error queue contained an unrelated order; message abandoned"
                    );
                }
                if (evidence.Attempts[failureId] != 3)
                    throw new InvalidOperationException("Unexpected failed order or attempt count");
                await receiver.CompleteMessageAsync(fault, token);
                Console.WriteLine(
                    "Orders: success and retry delivered to billing and shipping; attempts 1/3; failure 3 -> orders_error"
                );
                using var scope = scopes.CreateScope();
                var scheduler = scope.ServiceProvider.GetRequiredService<IMessageScheduler>();
                var due = DateTime.UtcNow.AddSeconds(3);
                await scheduler.ScheduleSend(
                    new Uri("queue:orders"),
                    due,
                    new SubmitOrder(scheduledId, "scheduled"),
                    token
                );
                var receipt = await evidence.ScheduledReceipts.Reader.ReadAsync(token);
                var billing = await evidence.Billing.Reader.ReadAsync(token);
                var shipping = await evidence.Shipping.Reader.ReadAsync(token);
                if (
                    receipt.Id != scheduledId
                    || receipt.Received < due.AddMilliseconds(-250)
                    || billing != scheduledId
                    || shipping != scheduledId
                )
                    throw new InvalidOperationException(
                        "Scheduled order arrived unexpectedly or early"
                    );
                Console.WriteLine(
                    "Scheduled order: delivered to billing and shipping after due time"
                );
                evidence.Succeeded = true;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Orders sample failed: {ex}");
            }
            finally
            {
                lifetime.StopApplication();
            }
        }
    }
}
