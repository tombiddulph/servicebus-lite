using Azure.Messaging.ServiceBus;

// This worker is intentionally killed while a delivery is held, without disposing
// its receiver. Its single stdout line is the synchronization point for the test.
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
await using var client = new ServiceBusClient(args[0]);
if (args[1] == "session")
{
    await using var receiver = await client.AcceptSessionAsync(
        "lifecycle",
        "worker-session",
        cancellationToken: timeout.Token
    );
    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token)
        ?? throw new InvalidOperationException("No session message received.");
    Console.WriteLine($"{message.SequenceNumber}|{message.DeliveryCount}|{message.LockedUntil:O}");
    await Task.Delay(Timeout.InfiniteTimeSpan);
}
else
{
    await using var receiver = client.CreateReceiver("lifecycle");
    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token)
        ?? throw new InvalidOperationException("No message received.");
    Console.WriteLine($"{message.SequenceNumber}|{message.DeliveryCount}|{message.LockedUntil:O}");
    await Task.Delay(Timeout.InfiniteTimeSpan);
}
