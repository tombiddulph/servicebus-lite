#:project ../../src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
#:project ../../src/ServiceBusLite.Management/ServiceBusLite.Management.csproj
#:property PublishAot=false
#:property Nullable=enable

using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Pipes;
using System.Net;
using System.Net.Sockets;
using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

using var store = new QueueMetadataStore(null);
store.TryAdd(
    new(
        "orders",
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>"""
    )
);
using var reservation = new TcpListener(IPAddress.Loopback, 0);
reservation.Start();
using var host = new AmqpHost(((IPEndPoint)reservation.LocalEndpoint).Port, store);
reservation.Stop();
host.Start();
var reader = host.CreateManagementReader();
var queue = (await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items.Single().Id;
var body = new byte[128 * 1024];
string[] columns = ["order", "region", "status"];
for (int i = 0; i < 100; i++)
{
    var properties = new Dictionary<string, PropertyValue>
    {
        ["order"] = new("string", $"order-{i:D3}"),
        ["region"] = new("string", "west"),
        ["status"] = new("string", "pending"),
    };
    await ((IMessageSender)reader).SendAsync(
        new(queue, body, properties, MessageId: $"m{i:D3}"),
        default
    );
}

var plain = new MessageQuery(queue, Limit: 100);
var projected = plain with { PropertyNames = columns };
var instance = $"grid-{Guid.NewGuid():N}"[..20];
var server = await LocalManagementServer.StartAsync(
    new()
    {
        Enabled = true,
        Instance = instance,
        Reader = reader,
    }
);
try
{
    var options = new LocalManagementClientOptions
    {
        Instance = instance,
        Capability = server.Capability,
    };
    var counts = await CountFramesAsync(options);
    await using var client = await LocalManagementClient.ConnectAsync(options);
    List<double>[] times =
    [
        [],
        [],
    ];
    for (int round = 0; round <= 5; round++)
    {
        for (int step = 0; step < 2; step++)
        {
            int path = (round + step) % 2;
            var start = Stopwatch.GetTimestamp();
            await RefreshAsync(client, path == 1);
            var elapsed = Stopwatch.GetElapsedTime(start);
            if (round > 0)
            {
                times[path].Add(elapsed.TotalMilliseconds);
            }
        }
    }
    Console.WriteLine("Path\tRequests\tFramed bytes\tMedian ms");
    for (int i = 0; i < 2; i++)
    {
        Console.WriteLine(
            $"{(i == 0 ? "Detail" : "Page")}\t{counts[i].Requests}\t{counts[i].Bytes}\t{times[i].Order().ElementAt(2):F1}"
        );
    }
}
finally
{
    await server.DisposeAsync();
    File.Delete(LocalManagementChannel.GetDescriptorPath(instance) + ".lock");
}

async Task RefreshAsync(LocalManagementClient client, bool project)
{
    var page = await client.ListMessagesAsync(project ? projected : plain, default);
    if (page.Items.Count != 100 || page.NextSequence != null)
    {
        throw new InvalidDataException("Incomplete page.");
    }
    for (int i = 0; i < page.Items.Count; i++)
    {
        var row = page.Items[i];
        var detail = project ? null : await client.GetMessageAsync(row.Key, default);
        string? Cell(string name) =>
            project ? row.PropertyValues![name] : detail!.ApplicationProperties[name].Value;
        if (
            row.MessageId != $"m{i:D3}"
            || Cell("order") != $"order-{i:D3}"
            || Cell("region") != "west"
            || Cell("status") != "pending"
        )
        {
            throw new InvalidDataException($"Unexpected row {i}.");
        }
    }
}

// Untimed, sequential exchanges only. Forward each v1 frame unchanged, including its length prefix.
async Task<(int Requests, long Bytes)[]> CountFramesAsync(LocalManagementClientOptions options)
{
    const PipeOptions flags = PipeOptions.Asynchronous | PipeOptions.CurrentUserOnly;
    var relay = $"tap-{Guid.NewGuid():N}"[..20];
    using var front = new NamedPipeServerStream(
        LocalManagementChannel.GetPipeName(relay),
        PipeDirection.InOut,
        1,
        PipeTransmissionMode.Byte,
        flags
    );
    using var back = new NamedPipeClientStream(
        ".",
        LocalManagementChannel.GetPipeName(instance),
        PipeDirection.InOut,
        flags
    );
    using var stop = new CancellationTokenSource(TimeSpan.FromMinutes(1));
    await back.ConnectAsync(stop.Token);
    int requests = 0;
    long bytes = 0;
    var buffer = new byte[LocalManagementChannel.DefaultMaxResponseBytes + 4];
    var pump = RelayAsync();
    await using var client = await LocalManagementClient.ConnectAsync(
        options with
        {
            Instance = relay,
        }
    );
    try
    {
        var counts = new (int, long)[2];
        for (int i = 0; i < 2; i++)
        {
            // Snapshot after the handshake, then after each completed refresh.
            var before = (requests, bytes);
            await RefreshAsync(client, i == 1);
            counts[i] = (requests - before.requests, bytes - before.bytes);
        }
        return counts;
    }
    finally
    {
        stop.Cancel();
        try
        {
            await pump;
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
    }

    async Task RelayAsync()
    {
        await front.WaitForConnectionAsync(stop.Token);
        while (true)
        {
            await ForwardAsync(front, back);
            requests++;
            await ForwardAsync(back, front);
        }
    }

    async Task ForwardAsync(Stream from, Stream to)
    {
        await from.ReadExactlyAsync(buffer.AsMemory(0, 4), stop.Token);
        int length = BinaryPrimitives.ReadInt32BigEndian(buffer);
        await from.ReadExactlyAsync(buffer.AsMemory(4, length), stop.Token);
        bytes += 4 + length;
        await to.WriteAsync(buffer.AsMemory(0, 4 + length), stop.Token);
    }
}
