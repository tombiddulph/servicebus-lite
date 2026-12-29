using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;

if (args[0] == "idle")
{
    var host = await ServiceBusLiteHost.StartAsync(options =>
    {
        options.DatabasePath = args[1];
        options.InitialTime = DateTimeOffset.Parse(
            args[2],
            System.Globalization.CultureInfo.InvariantCulture
        );
    });
    await host.Administration.CreateQueueAsync(
        new CreateQueueOptions("persist-q") { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) }
    );
    var sender = host.CreateClient().CreateSender("persist-q");
    // Establish the link at T, so a durable attach cannot mask a missing send timestamp.
    await sender.SendMessageAsync(new ServiceBusMessage("first"));
    host.AdvanceTime(TimeSpan.FromMinutes(4));
    await sender.SendMessageAsync(new ServiceBusMessage("keep-alive"));
    Environment.Exit(0);
}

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
