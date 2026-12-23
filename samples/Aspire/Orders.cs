using System.Data.Common;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

internal sealed record Order(int Id, int Quantity)
{
    public const string Queue = "orders";
}

internal sealed record OrderRepair(int Quantity);

internal static class OrdersMessaging
{
    public static void AddOrdersClient(this IHostApplicationBuilder builder)
    {
        builder.Logging.AddFilter("Azure.Messaging.ServiceBus", LogLevel.Warning);
        builder.AddAzureServiceBusClient("messaging", settings =>
        {
            var connection = new DbConnectionStringBuilder { ConnectionString = settings.ConnectionString };
            if (!connection.TryGetValue("UseDevelopmentEmulator", out var flag) ||
                !string.Equals(flag.ToString(), "true", StringComparison.OrdinalIgnoreCase) ||
                ServiceBusConnectionStringProperties.Parse(settings.ConnectionString).Endpoint is not { IsLoopback: true })
            {
                throw new InvalidOperationException("Start this sample through the AppHost with a local emulator.");
            }
        });
    }
}
