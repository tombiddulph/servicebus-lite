using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

namespace FunctionApp;

public sealed record Receipt(
    string Source,
    string? OriginalMessageId,
    int DeliveryCount,
    string Action);

public sealed partial class Functions
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly ServiceBusSender _receipts;
    private readonly ILogger<Functions> _logger;

    [LoggerMessage(
        Level = LogLevel.Information,
        Message = "FUNCTIONS_TEST_RECEIPT source={Source} id={MessageId} delivery={DeliveryCount} action={Action}")]
    private static partial void LogReceipt(
        ILogger logger,
        string source,
        string? messageId,
        int deliveryCount,
        string action);

    public Functions(ServiceBusSender receipts, ILogger<Functions> logger)
    {
        _receipts = receipts;
        _logger = logger;
    }

    [Function(nameof(ProcessOrders))]
    public Task ProcessOrders(
        [ServiceBusTrigger("Orders", Connection = "ServiceBus")] ServiceBusReceivedMessage message,
        ServiceBusMessageActions actions,
        CancellationToken cancellationToken) =>
        HandleAsync("Orders", message, actions, cancellationToken);

    [Function(nameof(ProcessEvents))]
    public Task ProcessEvents(
        [ServiceBusTrigger("Events", "MixedCaseSub", Connection = "ServiceBus")] ServiceBusReceivedMessage message,
        ServiceBusMessageActions actions,
        CancellationToken cancellationToken) =>
        HandleAsync("Events/Subscriptions/MixedCaseSub", message, actions, cancellationToken);

    private async Task HandleAsync(
        string source,
        ServiceBusReceivedMessage message,
        ServiceBusMessageActions actions,
        CancellationToken cancellationToken)
    {
        var kind = message.Body.ToString();
        var deliveryCount = message.DeliveryCount;
        var fail = kind == "poison" || (kind == "transient" && deliveryCount < 2);
        var action = fail ? "abandoned" : "completed";
        var receipt = new Receipt(source, message.MessageId, deliveryCount, action);
        await _receipts.SendMessageAsync(new ServiceBusMessage(JsonSerializer.Serialize(receipt, JsonOptions))
        {
            MessageId = $"receipt-{Guid.NewGuid():N}",
            ContentType = "application/json"
        }, cancellationToken);
        LogReceipt(_logger, receipt.Source, receipt.OriginalMessageId, receipt.DeliveryCount, receipt.Action);

        if (fail)
        {
            await actions.AbandonMessageAsync(message, cancellationToken: cancellationToken);
        }
        else
        {
            await actions.CompleteMessageAsync(message, cancellationToken: cancellationToken);
        }
    }
}
