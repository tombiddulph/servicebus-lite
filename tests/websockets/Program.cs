using System.Net;
using System.Net.WebSockets;
using System.Security.Cryptography.X509Certificates;
using Azure.Messaging.ServiceBus;

if (args.Length != 2 || !int.TryParse(args[0], out var port) || port is < 1 or > 65535 || !File.Exists(args[1]))
{
    Console.Error.WriteLine("Usage: WebSocketsProbe <HTTPS admin port> <server certificate PEM>");
    return 2;
}

using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
var ct = timeout.Token;
using var certificate = X509Certificate2.CreateFromPemFile(args[1]);
var uri = new Uri($"wss://127.0.0.1:{port}/$servicebus/websocket");
bool ValidCertificate(X509Certificate? actual) =>
    actual is not null && actual.GetRawCertData().AsSpan().SequenceEqual(certificate.RawData);

ClientWebSocket Socket(string? protocol)
{
    var socket = new ClientWebSocket();
    socket.Options.Proxy = null;
    socket.Options.RemoteCertificateValidationCallback = (_, cert, _, _) => ValidCertificate(cert);
    if (protocol is not null) { socket.Options.AddSubProtocol(protocol); }
    return socket;
}

async Task RejectUpgradeAsync(Uri endpoint, string? protocol)
{
    using var socket = Socket(protocol);
    try
    {
        await socket.ConnectAsync(endpoint, ct);
    }
    catch (WebSocketException) when (!ct.IsCancellationRequested)
    {
        return;
    }
    throw new InvalidOperationException($"Unexpected upgrade: {endpoint}, protocol={protocol ?? "<none>"}");
}

try
{
    await RejectUpgradeAsync(new Uri($"wss://127.0.0.1:{port}/wrong"), "AMQPWSB10");
    await RejectUpgradeAsync(uri, "wrong-protocol");
    await RejectUpgradeAsync(uri, null);
    using (var http = new HttpClient(new HttpClientHandler
    {
        Proxy = null,
        UseProxy = false,
        ServerCertificateCustomValidationCallback = (_, cert, _, _) => ValidCertificate(cert)
    }))
    using (var response = await http.GetAsync($"https://127.0.0.1:{port}/$servicebus/websocket", ct))
    {
        if (response.StatusCode == HttpStatusCode.SwitchingProtocols || response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Non-upgrade request unexpectedly accepted: {response.StatusCode}");
        }
    }

    // A protocol header split across WebSocket fragments must reach the AMQP stream intact.
    using (var socket = Socket("AMQPWSB10"))
    {
        await socket.ConnectAsync(uri, ct);
        if (socket.SubProtocol != "AMQPWSB10") { throw new InvalidOperationException("Wrong negotiated subprotocol."); }
        byte[] header = [0x41, 0x4d, 0x51, 0x50, 3, 1, 0, 0];
        await socket.SendAsync(header.AsMemory(0, 3), WebSocketMessageType.Binary, false, ct);
        await socket.SendAsync(header.AsMemory(3), WebSocketMessageType.Binary, true, ct);
        var received = new byte[8];
        var offset = 0;
        while (offset < received.Length)
        {
            var part = await socket.ReceiveAsync(received.AsMemory(offset), ct);
            if (part.MessageType != WebSocketMessageType.Binary || part.Count == 0)
            {
                throw new InvalidOperationException("Expected a binary SASL protocol header.");
            }
            offset += part.Count;
        }
        if (!received.AsSpan().SequenceEqual(header)) { throw new InvalidOperationException("Unexpected SASL protocol header."); }
        socket.Abort();
    }

    var connection = $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
    await using var client = new ServiceBusClient(connection, new ServiceBusClientOptions
    {
        TransportType = ServiceBusTransportType.AmqpWebSockets,
        CustomEndpointAddress = new Uri($"amqps://127.0.0.1:{port}"),
        CertificateValidationCallback = (_, cert, _, _) => ValidCertificate(cert),
        WebProxy = new WebProxy(),
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
    });
    await using var sender = client.CreateSender("native-smoke");
    await using var receiver = client.CreateReceiver("native-smoke");
    var id = Guid.NewGuid().ToString("N");
    await sender.SendMessageAsync(new ServiceBusMessage("websocket probe") { MessageId = id }, ct);
    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
    if (message?.MessageId != id || message.Body.ToString() != "websocket probe")
    {
        throw new InvalidOperationException("SDK received an unexpected message; use a fresh native-smoke queue.");
    }
    await receiver.AbandonMessageAsync(message, cancellationToken: ct);
    message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
    if (message?.MessageId != id || message.DeliveryCount != 2)
    {
        throw new InvalidOperationException("SDK did not receive the abandoned message again.");
    }
    await receiver.CompleteMessageAsync(message, ct);
    Console.WriteLine("PASS WebSocket upgrade negatives, fragmented SASL header, .NET send/receive/abandon/complete");
    return 0;
}
catch (Exception ex)
{
    Console.Error.WriteLine(ex);
    return 1;
}
