
using System.Buffers.Binary;
using Amqp;
using Amqp.Sasl;
using Amqp.Types;

namespace ServiceBusLite;
/// <summary>Local anonymous SASL, with a client-first transition to AMQP.</summary>
internal sealed class AnonymousListenerProfile(string mechanism = "ANONYMOUS") : SaslProfile(mechanism)
{
    protected override DescribedList GetStartCommand(string hostname) => throw new NotSupportedException();

    protected override DescribedList OnCommand(DescribedList command) =>
        command is SaslInit ? new SaslOutcome { Code = SaslCode.Ok } : throw new AmqpException(ErrorCode.NotAllowed, "Expected SASL init.");

    protected override ITransport UpgradeTransport(ITransport transport) =>
        new ClientFirstTransport((IAsyncTransport)transport);

    // AMQPNetLite eagerly writes its header and OPEN. If they share a TCP read with
    // SASL outcome, rhea 3.0.5 buffers them until another read, stalling both peers.
    // The client's next byte proves it has moved on to the AMQP protocol header.
    private sealed class ClientFirstTransport(IAsyncTransport inner) : IAsyncTransport
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private SessionEndBarrier? _ends;

        public void SetConnection(Connection connection)
        {
            _ends = connection.Handler as SessionEndBarrier;
            inner.SetConnection(connection);
        }
        public void Send(ByteBuffer buffer) => inner.Send(buffer);
        public int Receive(byte[] buffer, int offset, int count) => inner.Receive(buffer, offset, count);

        public Task SendAsync(IList<ByteBuffer> buffers, int size)
        {
            _ends?.Writing(buffers);
            return _started.Task.IsCompletedSuccessfully ? inner.SendAsync(buffers, size) : SendFirstAsync(buffers, size);
        }

        private async Task SendFirstAsync(IList<ByteBuffer> buffers, int size)
        {
            await _started.Task.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            await inner.SendAsync(buffers, size).ConfigureAwait(false);
        }

        public async Task<int> ReceiveAsync(byte[] buffer, int offset, int count)
        {
            if (_ends?.Pending is { } pending)
            {
                await pending.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            }

            var read = await inner.ReceiveAsync(buffer, offset, count).ConfigureAwait(false);
            if (!_started.Task.IsCompleted)
            {
                if (read > 0)
                {
                    _started.TrySetResult();
                }
                else
                {
                    _started.TrySetCanceled();
                }
            }
            // AsyncPump reads the protocol header and size separately, then the
            // exact remainder of each frame. Inspect only the final read.
            if (read == count && offset >= 4)
            {
                LimitIncomingWindow(buffer.AsSpan(0, offset + read));
            }

            return read;
        }

        public void Close()
        {
            _started.TrySetCanceled();
            _ends?.Cancel();
            inner.Close();
        }
    }

    // AMQPNetLite 2.5.5 accounts for a transfer after writing it. A loopback
    // peer can acknowledge it first. With the .NET SDK's uint.MaxValue window,
    // next-incoming-id + window - next-outgoing-id then wraps to zero, so the
    // next delivery stalls. Use only half the advertised serial number space.
    internal static void LimitIncomingWindow(Span<byte> frame)
    {
        if (frame.Length < 8 || frame[5] != 0 || frame[4] < 2 ||
            BinaryPrimitives.ReadUInt32BigEndian(frame) != frame.Length)
        {
            return;
        }

        int start = frame[4] * 4;
        if (frame.Length - start < 12 || frame[start..] is not [0x00, 0x53, 0x13, ..])
        {
            return;
        }

        var list = frame[(start + 3)..];
        // Flow's first two fields are next-incoming-id and incoming-window.
        // Leave other descriptors, incomplete lists and other encodings alone.
        int first = list[0] switch
        {
            0xc0 when list[1] == list.Length - 2 && list[2] >= 4 => 3,
            0xd0 when BinaryPrimitives.ReadUInt32BigEndian(list[1..]) == list.Length - 5 &&
                BinaryPrimitives.ReadUInt32BigEndian(list[5..]) >= 4 => 9,
            _ => 0
        };
        if (first == 0 || list.Length <= first)
        {
            return;
        }

        int width = list[first] switch { 0x40 or 0x43 => 1, 0x52 => 2, 0x70 => 5, _ => 0 };
        if (width == 0 || list.Length < first + width + 5)
        {
            return;
        }

        var window = list[(first + width)..];
        if (window[0] == 0x70 && BinaryPrimitives.ReadUInt32BigEndian(window[1..]) == uint.MaxValue)
        {
            BinaryPrimitives.WriteUInt32BigEndian(window[1..], int.MaxValue);
        }
    }
}
