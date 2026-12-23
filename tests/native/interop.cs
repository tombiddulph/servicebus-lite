#:property PublishAot=false
#:package Azure.Messaging.ServiceBus@7.21.0

using Azure.Messaging.ServiceBus;

if (args.Length != 1 || !ushort.TryParse(args[0], out var port) || port == 0)
{
    throw new ArgumentException("Expected the loopback AMQP port.");
}

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
var token = deadline.Token;
await using var client = new ServiceBusClient(
    $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
    new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) } });
await using var receiver = client.CreateReceiver("native-smoke");
await using var sender = client.CreateSender("native-smoke");
const string unicode = "İstanbul · 東京 · café · e\u0301 · 🚀";
await sender.SendMessageAsync(new ServiceBusMessage(unicode)
{
    MessageId = "single-1",
    ApplicationProperties = { ["count"] = 42, ["label"] = unicode }
}, token);
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
if (message is null || message.MessageId != "single-1" || message.Body.ToString() != unicode ||
    message.ApplicationProperties["label"] as string != unicode ||
    message.ApplicationProperties["count"] is not (42 or 42L))
{
    throw new InvalidOperationException("Expected single message with an integer count.");
}

await receiver.CompleteMessageAsync(message, token);
using var batch = await sender.CreateMessageBatchAsync(token);
for (byte index = 0; index < 2; index++)
{
    if (!batch.TryAddMessage(new ServiceBusMessage(new byte[] { index, 0, 255 })
        {
            MessageId = $"net-{index}",
            ApplicationProperties = { ["index"] = (int)index }
        }))
    {
        throw new InvalidOperationException("Unexpected batch size rejection.");
    }
}

await sender.SendMessagesAsync(batch, token);
for (byte index = 0; index < 2; index++)
{
    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (received is null || received.MessageId != $"net-{index}" ||
        !received.Body.ToMemory().Span.SequenceEqual(new byte[] { index, 0, 255 }) ||
        received.ApplicationProperties["index"] is not int actual || actual != index)
    {
        throw new InvalidOperationException($"Batch member {index} was missing or changed.");
    }
    await receiver.CompleteMessageAsync(received, token);
}
if (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), token) is not null)
{
    throw new InvalidOperationException("Queue was not empty after settlement.");
}
Console.WriteLine("PASS single and batched SDK delivery, typed properties and settlement");
