using Azure.Messaging.ServiceBus;

if (args.Length < 2 || !args[0].Equals("send", StringComparison.Ordinal))
{
    Console.Error.WriteLine("Usage: Probe send queue:<entity>:<id>:<body>|topic:<entity>:<id>:<body> [...]");
    return 2;
}

var connection = Environment.GetEnvironmentVariable("ServiceBus");
if (string.IsNullOrWhiteSpace(connection))
{
    Console.Error.WriteLine("The ServiceBus app setting is required.");
    return 2;
}

await using var client = new ServiceBusClient(connection);
var senders = new Dictionary<string, ServiceBusSender>(StringComparer.Ordinal);
try
{
    foreach (var spec in args.Skip(1))
    {
        var parts = spec.Split(':', 4, StringSplitOptions.None);
        if (parts.Length != 4 || parts[0] is not ("queue" or "topic") || parts.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException($"Invalid send specification '{spec}'.");
        }

        var (kind, entity, id, body) = (parts[0], parts[1], parts[2], parts[3]);
        if (!senders.TryGetValue(entity, out var sender))
        {
            sender = client.CreateSender(entity);
            senders.Add(entity, sender);
        }
        await sender.SendMessageAsync(new ServiceBusMessage(body)
        {
            MessageId = id,
            ContentType = "text/plain"
        });
        Console.WriteLine($"SENT {kind} {entity} {id}");
    }
    return 0;
}
catch (Exception ex)
{
    Console.Error.WriteLine($"PROBE_FAILED {ex.GetType().Name}: {ex.Message}");
    return 1;
}
finally
{
    foreach (var sender in senders.Values)
    {
        await sender.DisposeAsync();
    }
}
