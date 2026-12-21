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
app.MapPost("/orders", async (Order order, ServiceBusSender sender, CancellationToken ct) =>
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
    await sender.SendMessageAsync(message, ct);
    return Results.Accepted(value: new { message.MessageId });
});

app.MapGet("/orders/dead-letters", async (ServiceBusReceiver deadLetters, CancellationToken ct) =>
{
    var messages = await deadLetters.PeekMessagesAsync(10, fromSequenceNumber: 0, cancellationToken: ct);
    return messages.Select(m => new { m.MessageId, m.DeadLetterReason, m.DeadLetterErrorDescription });
});

await app.RunAsync();
