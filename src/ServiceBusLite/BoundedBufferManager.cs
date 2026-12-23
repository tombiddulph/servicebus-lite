
using Amqp;

namespace ServiceBusLite;
/// <summary>
/// Bounds AMQPNetLite's growable frame and delivery assembly buffers while still
/// allowing valid fragmented deliveries up to the broker's 256 KiB completion limit.
/// </summary>
internal sealed class BoundedBufferManager : IBufferManager
{
    // Conservatively covers a first-frame prefix (up to the 256 KiB frame limit)
    // plus a 256 KiB payload, doubled for buffer growth.
    internal const int MaxBufferSize = 4 * AmqpHost.MaxMessageSize;
    private const int MinBufferSize = 1024;
    private const long MaxMemorySize = 4L * MaxBufferSize;
    private const string LimitMessage = "In-flight AMQP delivery exceeds the 1 MiB assembly limit.";

    private readonly BufferManager _buffers = new(MinBufferSize, MaxBufferSize, MaxMemorySize);

    public ArraySegment<byte> TakeBuffer(int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bufferSize);
        if (bufferSize > MaxBufferSize)
        {
            throw new AmqpException(ErrorCode.MessageSizeExceeded, LimitMessage);
        }

        return ((IBufferManager)_buffers).TakeBuffer(bufferSize);
    }

    public void ReturnBuffer(ArraySegment<byte> buffer)
    {
        if (buffer.Array is { Length: <= MaxBufferSize })
        {
            ((IBufferManager)_buffers).ReturnBuffer(buffer);
        }
    }
}
