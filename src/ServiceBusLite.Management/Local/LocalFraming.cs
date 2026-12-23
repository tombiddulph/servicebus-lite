using System.Buffers.Binary;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace ServiceBusLite.Management.Local;

internal static class LocalFraming
{
    public static async ValueTask WriteFrameAsync(Stream stream, LocalFrame frame, int maxBytes, CancellationToken cancellationToken)
    {
        if (maxBytes is <= 0 or > LocalManagementChannel.MaximumFrameBytes)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBytes));
        }

        byte[] bytes;
        try
        {
            bytes = JsonSerializer.SerializeToUtf8Bytes(frame, LocalManagementJsonContext.Default.LocalFrame);
        }
        catch (JsonException ex)
        {
            throw new LocalChannelException(LocalChannelError.ProtocolError, "The local channel frame could not be encoded.", ex);
        }

        if (bytes.Length > maxBytes || bytes.Length > LocalManagementChannel.MaximumFrameBytes)
        {
            throw new LocalChannelException(LocalChannelError.FrameTooLarge, "The local channel frame exceeds the configured bound.");
        }

        Span<byte> header = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, bytes.Length);
        await stream.WriteAsync(header.ToArray(), cancellationToken).ConfigureAwait(false);
        await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
        await stream.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    public static async ValueTask<LocalFrame> ReadFrameAsync(Stream stream, int maxBytes, CancellationToken cancellationToken)
    {
        if (maxBytes is <= 0 or > LocalManagementChannel.MaximumFrameBytes)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBytes));
        }

        var header = new byte[4];
        await stream.ReadExactlyAsync(header, cancellationToken).ConfigureAwait(false);
        var length = BinaryPrimitives.ReadInt32BigEndian(header);
        if (length <= 0)
        {
            throw new LocalChannelException(LocalChannelError.ProtocolError, "The local channel frame length is invalid.");
        }

        if (length > maxBytes || length > LocalManagementChannel.MaximumFrameBytes)
        {
            throw new LocalChannelException(LocalChannelError.FrameTooLarge, "The local channel frame exceeds the configured bound.");
        }

        var bytes = new byte[length];
        await stream.ReadExactlyAsync(bytes, cancellationToken).ConfigureAwait(false);
        try
        {
            return JsonSerializer.Deserialize(bytes, LocalManagementJsonContext.Default.LocalFrame)
                ?? throw new LocalChannelException(LocalChannelError.ProtocolError, "The local channel frame is empty.");
        }
        catch (JsonException ex)
        {
            throw new LocalChannelException(LocalChannelError.ProtocolError, "The local channel frame is malformed.", ex);
        }
    }
}

internal static class LocalPayload
{
    public static JsonElement Encode<T>(T value, JsonTypeInfo<T> typeInfo) =>
        JsonSerializer.SerializeToElement(value, typeInfo);

    public static T DecodeRequired<T>(JsonElement? payload, JsonTypeInfo<T> typeInfo)
    {
        if (payload is not { } element || element.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "The request payload is missing.");
        }

        try
        {
            return JsonSerializer.Deserialize(element, typeInfo)
                ?? throw new ManagementException(ManagementError.InvalidRequest, "The request payload is invalid.");
        }
        catch (JsonException)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "The request payload is invalid.");
        }
    }

    public static T? DecodeOptional<T>(JsonElement? payload, JsonTypeInfo<T> typeInfo)
    {
        if (payload is not { } element || element.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            return default;
        }

        try
        {
            return JsonSerializer.Deserialize(element, typeInfo);
        }
        catch (JsonException)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "The request payload is invalid.");
        }
    }
}
