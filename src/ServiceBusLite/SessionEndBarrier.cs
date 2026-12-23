
using Amqp;
using Amqp.Handler;
using EventId = Amqp.Handler.EventId;

namespace ServiceBusLite;
// AMQPNetLite 2.5.5 frees a channel when OnEnd returns, even when END is
// queued behind a concurrent transfer. A new BEGIN bypasses that session's
// queue. Hold the read pump until END reaches the connection's ordered writer.
internal sealed class SessionEndBarrier(IHandler inner) : IHandler
{
    private readonly Lock _sync = new();
    private int _remaining;
    private volatile TaskCompletionSource? _pending;

    public Task? Pending => _pending?.Task;

    public bool CanHandle(EventId id) => id == EventId.SessionLocalClose || inner.CanHandle(id);

    public void Handle(Event e)
    {
        if (e.Id == EventId.SessionLocalClose)
        {
            lock (_sync)
            {
                _remaining++;
                _pending ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
        if (inner.CanHandle(e.Id))
        {
            inner.Handle(e);
        }
    }

    public void Writing(IList<ByteBuffer> buffers)
    {
        if (_pending is null)
        {
            return;
        }

        // Each outgoing buffer is one encoded frame. The listener writes
        // an eight-byte header followed by a smallulong descriptor.
        foreach (var buffer in buffers)
        {
            if (buffer.Buffer.AsSpan(buffer.Offset, buffer.Length) is not
                [_, _, _, _, 2, 0, _, _, 0, 0x53, 0x17, ..])
            {
                continue;
            }

            lock (_sync)
            {
                if (--_remaining == 0)
                {
                    _pending!.TrySetResult();
                    _pending = null;
                }
            }
        }
    }

    public void Cancel() => _pending?.TrySetCanceled();
}
