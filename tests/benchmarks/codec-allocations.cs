#:package Azure.Messaging.ServiceBus
#:project ../../src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
#:project ../../src/ServiceBusLite.Management/ServiceBusLite.Management.csproj
#:property PublishAot=false
#:property Nullable=enable

using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;

using var store = new QueueMetadataStore(null);
store.TryAdd(
    new(
        "orders",
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>"""
    )
);
using var reservation = new TcpListener(IPAddress.Loopback, 0);
reservation.Start();
int port = ((IPEndPoint)reservation.LocalEndpoint).Port;
using var host = new AmqpHost(port, store);
reservation.Stop();
host.Start();
((ServiceBusLite.Management.IActivityCapture)host.CreateManagementReader()).SetCapture(false);
await using var client = new ServiceBusClient(
    $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
    new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0 } }
);
await using var sender = client.CreateSender("orders");
await using var receiver = client.CreateReceiver("orders");

foreach (int size in new[] { 256, 250 * 1024 })
{
    Console.WriteLine($"{size} byte body, KiB/op");
    byte[] body = new byte[size];
    byte[] wire = AmqpMessageCodec.Encode(
        new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "existing", FieldMask = 1 },
            Body = AmqpBody.FromData([body]),
        }
    );
    byte[] missing = AmqpMessageCodec.Encode(
        new AmqpMessageContent { Body = AmqpBody.FromData([body]) }
    );
    using var queue = new MessageQueue("codec");
    queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
    ReceivedMessage received = queue.Receive(ReceiveMode.PeekLock)!;
    Measure("DecodeSend", () => AmqpMessageCodec.DecodeSend(wire, 0));
    Measure("DecodeSend (generate ID)", () => AmqpMessageCodec.DecodeSend(missing, 0));
    Measure("DecodeEnvelope", () => AmqpMessageCodec.DecodeEnvelope(wire));
    Measure("CreateDelivery", () => AmqpMessageCodec.CreateDelivery(received).Dispose());

    async Task RoundTrip()
    {
        await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = "existing" });
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        if (
            message is null
            || message.MessageId != "existing"
            || !message.Body.ToMemory().Span.SequenceEqual(body)
        )
        {
            throw new InvalidOperationException("Invalid SDK round trip.");
        }
        await receiver.CompleteMessageAsync(message);
    }

    for (int i = 0; i < 10; i++)
    {
        await RoundTrip();
    }
    long before = GC.GetTotalAllocatedBytes(true);
    for (int i = 0; i < 100; i++)
    {
        await RoundTrip();
    }
    double kib = (GC.GetTotalAllocatedBytes(true) - before) / (100 * 1024d);
    Console.WriteLine($"SDK send/receive/complete: {kib:F2}");
}

static void Measure(string name, Action operation)
{
    for (int i = 0; i < 20; i++)
    {
        operation();
    }
    long before = GC.GetAllocatedBytesForCurrentThread();
    for (int i = 0; i < 500; i++)
    {
        operation();
    }
    double kib = (GC.GetAllocatedBytesForCurrentThread() - before) / (500 * 1024d);
    Console.WriteLine($"{name}: {kib:F2}");
}
