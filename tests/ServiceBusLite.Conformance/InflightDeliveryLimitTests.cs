using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Amqp;
using Amqp.Framing;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Native.Codec;
using Xunit;
using AzureAmqp = Microsoft.Azure.Amqp;

namespace ServiceBusLite.Conformance;

public sealed class InflightDeliveryLimitTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(0u, uint.MaxValue)]
    [InlineData(1u, uint.MaxValue)]
    [InlineData(256u, uint.MaxValue)]
    [InlineData(1u, 0u)]
    [InlineData(1u, 2048u)]
    public async Task Native_listener_accepts_bounded_and_unbounded_flow_windows(uint nextIncoming, uint window)
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(CallTimeout);
        using var peer = await RawAmqpPeer.ConnectAsync(
            port, "flow-window-" + Guid.NewGuid().ToString("N"), timeout.Token, receiver: true);
        await peer.DrainAsync(nextIncoming, window);
    }

    [Fact]
    public async Task Transfer_payload_with_flow_bytes_is_untouched()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(CallTimeout);
        var ct = timeout.Token;
        byte[] payload = [0, 0x53, 0x13, 0xc0, 7, 4, 0x43, 0x70, 255, 255, 255, 255];
        using var outbound = new Message { BodySection = new Data { Binary = payload } };
        var encoded = outbound.Encode();
        var wire = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray();
        using var peer = await RawAmqpPeer.ConnectAsync(port, "flow-payload", ct);
        await peer.SendTransferAsync(0, 0, [1, 2, 3, 4], more: false, wire, ct, settled: true);

        await using var client = CreateClient(port);
        await using var receiver = client.CreateReceiver("orders");
        var received = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(received);
        Assert.Equal(payload, received.Body.ToMemory().ToArray());
        await receiver.CompleteMessageAsync(received, ct);
    }

    [Fact]
    public async Task Receiver_drain_with_zero_credit_gets_a_flow_response()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(CallTimeout);
        using var peer = await RawAmqpPeer.ConnectAsync(port, "idle-receiver", timeout.Token, receiver: true);
        await peer.DrainAsync();
        await peer.DrainAsync();
    }

    [Fact]
    public async Task Fragmented_delivery_is_assembled_within_the_bounded_buffer_and_accepted()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        // Keep the encoded message below 256 KiB while forcing several transfer frames.
        var body = new byte[256 * 1024 - 1024];
        for (int i = 0; i < body.Length; i++)
        {
            body[i] = (byte)('a' + i % 26);
        }

        using var outbound = new Message { BodySection = new Data { Binary = body } };
        var encoded = outbound.Encode();
        var payload = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray();
        Assert.InRange(payload.Length, 256 * 1024 - 2048, 256 * 1024 - 1);

        using var peer = await RawAmqpPeer.ConnectAsync(port, "fragmented", ct);
        var first = (int)Math.Min(60 * 1024, payload.Length);
        var second = (int)Math.Min(100 * 1024, payload.Length - first);
        await peer.SendTransferAsync(0, 0, [1, 2, 3, 4], more: true, payload.AsMemory(0, first), ct);
        await peer.SendTransferAsync(0, null, null, more: true, payload.AsMemory(first, second), ct);
        await peer.SendTransferAsync(0, null, null, more: false, payload.AsMemory(first + second), ct, settled: true);

        await using var client = CreateClient(port);
        await using var receiver = client.CreateReceiver("orders");
        var received = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(received);
        Assert.Equal(body, received.Body.ToMemory().ToArray());
        await receiver.CompleteMessageAsync(received, ct);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task Oversized_incomplete_transfer_is_rejected_without_exposing_payload_or_disrupting_the_other_connection()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("before"), ct);
        var before = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(before);
        Assert.Equal("before", before.Body.ToString());
        await receiver.CompleteMessageAsync(before, ct);

        var marker = "private-in-flight-payload-marker";
        var chunk = new byte[60 * 1024];
        Encoding.ASCII.GetBytes(marker).CopyTo(chunk, 0);
        Array.Fill(chunk, (byte)'x', Encoding.ASCII.GetByteCount(marker), chunk.Length - Encoding.ASCII.GetByteCount(marker));
        using var peer = await RawAmqpPeer.ConnectAsync(port, "oversized", ct);
        await peer.SendTransferAsync(0, 0, [5, 6, 7, 8], more: true, chunk, ct);
        for (int i = 0; i < 24; i++)
        {
            try
            {
                await peer.SendTransferAsync(0, null, null, more: true, chunk, ct);
            }
            catch (Exception exception) when (exception is IOException or SocketException or ObjectDisposedException)
            {
                break;
            }
        }

        var (detach, receivedBytes) = await peer.ReadDetachAsync(ct);
        Assert.True(detach.Closed);
        Assert.Equal(0u, detach.Handle);
        Assert.NotNull(detach.Error);
        Assert.Equal(AmqpMessageCodec.SizeExceededCondition, detach.Error!.Condition.ToString());
        Assert.DoesNotContain(marker, detach.Error.Description ?? string.Empty, StringComparison.Ordinal);
        Assert.DoesNotContain(marker, Encoding.ASCII.GetString(receivedBytes), StringComparison.Ordinal);

        // The independently established SDK connection remains usable.
        await sender.SendMessageAsync(new ServiceBusMessage("after"), ct);
        var after = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(after);
        Assert.Equal("after", after.Body.ToString());
        await receiver.CompleteMessageAsync(after, ct);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task Near_limit_messages_round_trip_through_the_listener_buffer_manager()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        var body = new string('m', 240 * 1024);
        await sender.SendMessageAsync(new ServiceBusMessage(body), ct);
        var received = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(received);
        Assert.Equal(body, received.Body.ToString());
        await receiver.CompleteMessageAsync(received, ct);
    }

    [Fact]
    public void Buffer_manager_caps_single_buffer_requests()
    {
        int bodyLength = AmqpMessageCodec.MaxMessageSize - 8;
        byte[] boundary = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromData([new byte[bodyLength]]),
        });
        Assert.Equal(AmqpMessageCodec.MaxMessageSize, boundary.Length);
        var segment = AmqpMessageCodec.DecodeSingle(boundary);
        Assert.True(segment.Payload.Length <= AmqpMessageCodec.MaxMessageSize);
        var error = Assert.Throws<InvalidDataException>(() =>
            AmqpMessageCodec.DecodeSingle(new byte[AmqpMessageCodec.MaxMessageSize + 1]));
        Assert.DoesNotContain("payload", error.Message, StringComparison.OrdinalIgnoreCase);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManagedSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class RawAmqpPeer : IDisposable
    {
        private readonly TcpClient _peer;
        private readonly NetworkStream _stream;
        private readonly CancellationToken _ct;

        private RawAmqpPeer(TcpClient peer, CancellationToken ct)
        {
            _peer = peer;
            _stream = peer.GetStream();
            _ct = ct;
        }

        public static async Task<RawAmqpPeer> ConnectAsync(int port, string linkName, CancellationToken ct, bool receiver = false)
        {
            var peer = new TcpClient();
            await peer.ConnectAsync(IPAddress.Loopback, port, ct);
            var raw = new RawAmqpPeer(peer, ct);
            try
            {
                await raw.NegotiateAsync(linkName, receiver);
                return raw;
            }
            catch
            {
                raw.Dispose();
                throw;
            }
        }

        public async Task SendTransferAsync(uint handle, uint? deliveryId, byte[]? tag, bool more, ReadOnlyMemory<byte> payload,
            CancellationToken ct, bool settled = false)
        {
            var transfer = new Microsoft.Azure.Amqp.Framing.Transfer
            {
                Handle = handle,
                More = more,
                Settled = settled
            };
            if (deliveryId is { } id)
            {
                transfer.DeliveryId = id;
                transfer.DeliveryTag = new ArraySegment<byte>(tag!);
            }
            await WriteFrameAsync(Microsoft.Azure.Amqp.Framing.FrameType.Amqp, 0, transfer, payload, ct);
        }

        public async Task<(Microsoft.Azure.Amqp.Framing.Detach Detach, byte[] Received)> ReadDetachAsync(CancellationToken ct)
        {
            using var received = new MemoryStream();
            while (true)
            {
                var bytes = await ReadFrameAsync(ct);
                received.Write(bytes);
                var frame = DecodeFrame(bytes);
                if (frame.Command is Microsoft.Azure.Amqp.Framing.Detach detach)
                {
                    return (detach, received.ToArray());
                }

                Assert.IsNotType<Microsoft.Azure.Amqp.Framing.Close>(frame.Command);
            }
        }

        public void Dispose()
        {
            _stream.Dispose();
            _peer.Dispose();
        }

        public async Task DrainAsync(uint nextIncoming = 0, uint incomingWindow = 1000)
        {
            await WriteFrameAsync(AzureAmqp.Framing.FrameType.Amqp, 0, new AzureAmqp.Framing.Flow
            {
                Handle = 0, NextIncomingId = nextIncoming, IncomingWindow = incomingWindow,
                DeliveryCount = 0, LinkCredit = 0, Drain = true,
                NextOutgoingId = 0, OutgoingWindow = 1000
            }, default, _ct);
            var response = await ReadUntilAsync<AzureAmqp.Framing.Flow>(_ct);
            Assert.Equal(0u, response.LinkCredit);
            Assert.Equal(0u, response.DeliveryCount);
        }

        private async Task NegotiateAsync(string linkName, bool receiver)
        {
            byte[] saslHeader = [(byte)'A', (byte)'M', (byte)'Q', (byte)'P', 3, 1, 0, 0];
            await _stream.WriteAsync(saslHeader, _ct);
            await ReadHeaderAsync(saslHeader);
            var mechanisms = DecodeFrame(await ReadFrameAsync(_ct));
            Assert.Equal(Microsoft.Azure.Amqp.Framing.FrameType.Sasl, mechanisms.Type);
            await WriteFrameAsync(Microsoft.Azure.Amqp.Framing.FrameType.Sasl, 0,
                new Microsoft.Azure.Amqp.Sasl.SaslInit { Mechanism = "ANONYMOUS" }, default, _ct);
            var outcome = DecodeFrame(await ReadFrameAsync(_ct));
            Assert.Equal(Microsoft.Azure.Amqp.Framing.FrameType.Sasl, outcome.Type);

            byte[] amqpHeader = [(byte)'A', (byte)'M', (byte)'Q', (byte)'P', 0, 1, 0, 0];
            await _stream.WriteAsync(amqpHeader, _ct);
            await ReadHeaderAsync(amqpHeader);
            await WriteFrameAsync(Microsoft.Azure.Amqp.Framing.FrameType.Amqp, 0,
                new Microsoft.Azure.Amqp.Framing.Open
                {
                    ContainerId = "raw-" + Guid.NewGuid().ToString("N"),
                    HostName = "127.0.0.1",
                    MaxFrameSize = 256 * 1024,
                    ChannelMax = 255,
                    IdleTimeOut = 0
                }, default, _ct);
            var serverOpen = await ReadUntilAsync<Microsoft.Azure.Amqp.Framing.Open>(_ct);
            Assert.NotNull(serverOpen);

            await WriteFrameAsync(Microsoft.Azure.Amqp.Framing.FrameType.Amqp, 0,
                new Microsoft.Azure.Amqp.Framing.Begin
                {
                    NextOutgoingId = 0,
                    IncomingWindow = 1000,
                    OutgoingWindow = 1000,
                    HandleMax = 100
                }, default, _ct);
            await ReadUntilAsync<Microsoft.Azure.Amqp.Framing.Begin>(_ct);
            await WriteFrameAsync(Microsoft.Azure.Amqp.Framing.FrameType.Amqp, 0,
                new Microsoft.Azure.Amqp.Framing.Attach
                {
                    LinkName = linkName,
                    Handle = 0,
                    Role = receiver,
                    Source = new Microsoft.Azure.Amqp.Framing.Source { Address = "orders" },
                    Target = new Microsoft.Azure.Amqp.Framing.Target { Address = "orders" }
                }, default, _ct);
            await ReadUntilAsync<Microsoft.Azure.Amqp.Framing.Attach>(_ct);
        }

        private async Task<T> ReadUntilAsync<T>(CancellationToken ct)
        {
            while (true)
            {
                var frame = DecodeFrame(await ReadFrameAsync(ct));
                if (frame.Command is T command)
                {
                    return command;
                }
            }
        }

        private async Task ReadHeaderAsync(byte[] expected)
        {
            var actual = new byte[expected.Length];
            await _stream.ReadExactlyAsync(actual, _ct);
            Assert.Equal(expected, actual);
        }

        private async Task<byte[]> ReadFrameAsync(CancellationToken ct)
        {
            var header = new byte[sizeof(uint)];
            await _stream.ReadExactlyAsync(header, ct);
            var size = BinaryPrimitives.ReadInt32BigEndian(header);
            Assert.InRange(size, 8, 512 * 1024);
            var frame = new byte[size];
            header.CopyTo(frame, 0);
            await _stream.ReadExactlyAsync(frame.AsMemory(header.Length), ct);
            return frame;
        }

        private async Task WriteFrameAsync(Microsoft.Azure.Amqp.Framing.FrameType type, ushort channel,
            Microsoft.Azure.Amqp.Framing.AmqpDescribed command, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            var encoded = new AzureAmqp.ByteBuffer(4096, true);
            command.Encode(encoded);
            var commandBytes = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length);
            var frame = new byte[8 + commandBytes.Length + payload.Length];
            BinaryPrimitives.WriteUInt32BigEndian(frame.AsSpan(0), (uint)frame.Length);
            frame[4] = 2;
            frame[5] = (byte)type;
            BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(6), channel);
            commandBytes.CopyTo(frame.AsSpan(8));
            payload.Span.CopyTo(frame.AsSpan(8 + commandBytes.Length));
            await _stream.WriteAsync(frame, ct);
            await _stream.FlushAsync(ct);
        }

        private static Microsoft.Azure.Amqp.Framing.Frame DecodeFrame(byte[] bytes)
        {
            var buffer = new AzureAmqp.ByteBuffer(new ArraySegment<byte>(bytes));
            var frame = new Microsoft.Azure.Amqp.Framing.Frame();
            frame.Decode(buffer);
            return frame;
        }
    }
}
