using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var builder = Host.CreateApplicationBuilder(args);
builder.AddOrdersClient();
builder.Services.AddHostedService<OrderWorker>();
await builder.Build().RunAsync();

internal sealed partial class OrderWorker(ServiceBusClient client, ILogger<OrderWorker> log) : BackgroundService
{
    [LoggerMessage(Level = LogLevel.Warning, Message = "Dead-lettered {MessageId}: {Reason}")]
    private static partial void LogDeadLettered(ILogger logger, string messageId, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "Completed {MessageId}")]
    private static partial void LogCompleted(ILogger logger, string messageId);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var receiver = client.CreateReceiver(Order.Queue);
        await foreach (var message in receiver.ReceiveMessagesAsync(stoppingToken))
        {
            Order? order;
            try
            {
                order = message.Body.ToObjectFromJson<Order>();
            }
            catch (JsonException)
            {
                order = null;
            }

            if (order is not { Id: > 0, Quantity: > 0 })
            {
                var reason = order is { Id: > 0 } ? "InvalidQuantity" : "InvalidOrder";
                await receiver.DeadLetterMessageAsync(message, reason, "Expected a positive order ID and quantity.", stoppingToken);
                LogDeadLettered(log, message.MessageId, reason);
                continue;
            }

            await receiver.CompleteMessageAsync(message, stoppingToken);
            LogCompleted(log, message.MessageId);
        }
    }
}
