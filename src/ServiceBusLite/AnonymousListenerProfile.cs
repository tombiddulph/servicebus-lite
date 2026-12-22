namespace ServiceBusLite;

using Amqp;
using Amqp.Sasl;
using Amqp.Types;

/// <summary>Local anonymous SASL, with a client-first transition to AMQP.</summary>
internal sealed class AnonymousListenerProfile() : SaslProfile("ANONYMOUS")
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

        public void SetConnection(Connection connection) => inner.SetConnection(connection);
        public void Send(ByteBuffer buffer) => inner.Send(buffer);
        public int Receive(byte[] buffer, int offset, int count) => inner.Receive(buffer, offset, count);

        public Task SendAsync(IList<ByteBuffer> buffers, int size) =>
            _started.Task.IsCompletedSuccessfully ? inner.SendAsync(buffers, size) : SendFirstAsync(buffers, size);

        private async Task SendFirstAsync(IList<ByteBuffer> buffers, int size)
        {
            await _started.Task.WaitAsync(TimeSpan.FromSeconds(10)).ConfigureAwait(false);
            await inner.SendAsync(buffers, size).ConfigureAwait(false);
        }

        public Task<int> ReceiveAsync(byte[] buffer, int offset, int count) =>
            _started.Task.IsCompleted ? inner.ReceiveAsync(buffer, offset, count) : ReceiveFirstAsync(buffer, offset, count);

        private async Task<int> ReceiveFirstAsync(byte[] buffer, int offset, int count)
        {
            var read = await inner.ReceiveAsync(buffer, offset, count).ConfigureAwait(false);
            if (read > 0)
                _started.TrySetResult();
            else
                _started.TrySetCanceled();
            return read;
        }

        public void Close()
        {
            _started.TrySetCanceled();
            inner.Close();
        }
    }
}
