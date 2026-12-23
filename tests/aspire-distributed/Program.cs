using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
var ct = deadline.Token;
var queue = args.Single();
var connection = Environment.GetEnvironmentVariable("MESSAGING_ADMIN_CONNECTION_STRING");
Console.WriteLine($"Admin host: {ServiceBusConnectionStringProperties.Parse(connection).Endpoint.Authority}");
var admin = new ServiceBusAdministrationClient(connection);
await admin.CreateQueueAsync(new CreateQueueOptions(queue) { LockDuration = TimeSpan.FromSeconds(2) }, ct);

await using var client = new ServiceBusClient(Environment.GetEnvironmentVariable("ConnectionStrings__messaging"));
await using var sender = client.CreateSender(queue);
await using var receiver = client.CreateReceiver(queue);
await sender.SendMessageAsync(new ServiceBusMessage(queue), ct);
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
if (message?.Body.ToString() != queue)
{
    throw new InvalidOperationException("Unexpected probe message.");
}
// Disconnect with the message locked. The test client must recover it after expiry.
