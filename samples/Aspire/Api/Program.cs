using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);
builder.AddOrdersClient();
builder.Services.AddSingleton(sp => sp.GetRequiredService<ServiceBusClient>().CreateSender(Order.Queue));
builder.Services.AddSingleton(sp => sp.GetRequiredService<ServiceBusClient>().CreateReceiver(
    Order.Queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }));

var app = builder.Build();
app.MapPost("/orders", async (Order order, HttpRequest request, ServiceBusSender sender, CancellationToken ct) =>
{
    if (order.Id <= 0)
    {
        return Results.BadRequest("Use a positive order ID.");
    }

    var message = new ServiceBusMessage(BinaryData.FromObjectAsJson(order))
    {
        MessageId = $"order-{order.Id}",
        ContentType = "application/json"
    };
    if (request.Headers.TryGetValue("traceparent", out var traceparent) &&
        traceparent.ToString() is { Length: > 0 } parent)
    {
        message.ApplicationProperties["traceparent"] = parent;
    }

    await sender.SendMessageAsync(message, ct);
    return Results.Accepted(value: new { message.MessageId });
});

app.MapGet("/orders/dead-letters", async (ServiceBusReceiver deadLetters, CancellationToken ct) =>
{
    var messages = await deadLetters.PeekMessagesAsync(10, fromSequenceNumber: 0, cancellationToken: ct);
    return messages.Select(m => new
    {
        m.MessageId,
        m.DeadLetterReason,
        m.DeadLetterErrorDescription,
        Order = TryReadOrder(m.Body)
    });
});

app.MapPost("/orders/dead-letters/{messageId}/resubmit", async (
    string messageId,
    OrderRepair repair,
    ServiceBusClient client,
    ServiceBusSender sender,
    CancellationToken ct) =>
{
    if (repair.Quantity <= 0)
    {
        return Results.BadRequest("Use a positive quantity.");
    }

    await using var dlq = client.CreateReceiver(
        Order.Queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
    var batch = await dlq.ReceiveMessagesAsync(25, TimeSpan.FromSeconds(2), ct);
    var target = batch.FirstOrDefault(m => string.Equals(m.MessageId, messageId, StringComparison.Ordinal));
    foreach (var other in batch)
    {
        if (!ReferenceEquals(other, target))
        {
            await dlq.AbandonMessageAsync(other, cancellationToken: ct);
        }
    }

    if (target is null)
    {
        return Results.NotFound($"Dead-lettered message '{messageId}' was not found.");
    }

    if (TryReadOrder(target.Body) is not { Id: > 0 } original)
    {
        await dlq.AbandonMessageAsync(target, cancellationToken: ct);
        return Results.UnprocessableEntity("Dead-lettered payload does not contain a valid order ID.");
    }

    var corrected = new Order(original.Id, repair.Quantity);
    var replacement = new ServiceBusMessage(BinaryData.FromObjectAsJson(corrected))
    {
        MessageId = $"{target.MessageId}-fixed",
        CorrelationId = target.MessageId,
        ContentType = "application/json"
    };
    foreach (var key in new[] { "traceparent", "Diagnostic-Id" })
    {
        if (target.ApplicationProperties.TryGetValue(key, out var value) && value is string trace && trace.Length > 0)
        {
            replacement.ApplicationProperties[key] = trace;
        }
    }

    await sender.SendMessageAsync(replacement, ct);
    await dlq.CompleteMessageAsync(target, ct);
    return Results.Accepted(value: new
    {
        ReplacedMessageId = target.MessageId,
        replacement.MessageId,
        Order = corrected
    });
});

await app.RunAsync();

static Order? TryReadOrder(BinaryData body)
{
    try
    {
        return body.ToObjectFromJson<Order>();
    }
    catch (JsonException)
    {
        return null;
    }
}
