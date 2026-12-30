using System.Buffers;
using System.Buffers.Binary;
using System.Collections;
using System.Globalization;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;

namespace ServiceBusLite.Native.Codec;

/// <summary>Canonical AMQP 1.0 value and section encoder.</summary>
internal static class AmqpEncoder
{
    private const byte Described = 0x00;
    private const byte Null = 0x40;
    private const byte BooleanTrue = 0x41;
    private const byte BooleanFalse = 0x42;
    private const byte UInt0 = 0x43;
    private const byte ULong0 = 0x44;
    private const byte List0 = 0x45;
    private const byte UByte = 0x50;
    private const byte Byte = 0x51;
    private const byte SmallUInt = 0x52;
    private const byte SmallULong = 0x53;
    private const byte SmallInt = 0x54;
    private const byte SmallLong = 0x55;
    private const byte Boolean = 0x56;
    private const byte UShort = 0x60;
    private const byte Short = 0x61;
    private const byte UInt = 0x70;
    private const byte Int = 0x71;
    private const byte Float = 0x72;
    private const byte Char = 0x73;
    private const byte Decimal32 = 0x74;
    private const byte ULong = 0x80;
    private const byte Long = 0x81;
    private const byte Double = 0x82;
    private const byte TimeStamp = 0x83;
    private const byte Decimal64 = 0x84;
    private const byte Decimal128 = 0x94;
    private const byte Uuid = 0x98;
    private const byte Binary8 = 0xa0;
    private const byte String8 = 0xa1;
    private const byte Symbol8 = 0xa3;
    private const byte Binary32 = 0xb0;
    private const byte String32 = 0xb1;
    private const byte Symbol32 = 0xb3;
    private const byte List8 = 0xc0;
    private const byte Map8 = 0xc1;
    private const byte List32 = 0xd0;
    private const byte Map32 = 0xd1;
    private const byte Array8 = 0xe0;
    private const byte Array32 = 0xf0;

    private const ulong HeaderCode = 0x70;
    private const ulong DeliveryAnnotationsCode = 0x71;
    private const ulong MessageAnnotationsCode = 0x72;
    private const ulong PropertiesCode = 0x73;
    private const ulong ApplicationPropertiesCode = 0x74;
    private const ulong DataCode = 0x75;
    private const ulong AmqpSequenceCode = 0x76;
    private const ulong AmqpValueCode = 0x77;
    private const ulong FooterCode = 0x78;

    private static readonly UTF8Encoding Utf8 = new(false, true);
    private static readonly DateTime Epoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    public static byte[] EncodeContent(AmqpMessageContent content)
    {
        ArgumentNullException.ThrowIfNull(content);
        var writer = new ArrayBufferWriter<byte>();
        if (content.Header is { } header)
        {
            WriteHeader(writer, header);
        }

        if (content.DeliveryAnnotations is { } deliveryAnnotations)
        {
            WriteMapSection(writer, DeliveryAnnotationsCode, deliveryAnnotations.Entries);
        }

        if (content.MessageAnnotations is { } messageAnnotations)
        {
            WriteMapSection(writer, MessageAnnotationsCode, messageAnnotations.Entries);
        }

        if (content.Properties is { } properties)
        {
            WriteProperties(writer, properties);
        }

        if (content.ApplicationProperties is { } applicationProperties)
        {
            WriteApplicationProperties(writer, applicationProperties);
        }

        if (content.Body is { } body)
        {
            switch (body.Kind)
            {
                case AmqpBodyKind.Data:
                    foreach (byte[] section in body.DataSections)
                    {
                        WriteDescriptor(writer, DataCode);
                        WriteValue(writer, section);
                    }

                    break;
                case AmqpBodyKind.AmqpSequence:
                    foreach (IReadOnlyList<object?> sequence in body.Sequences)
                    {
                        WriteDescriptor(writer, AmqpSequenceCode);
                        WriteList(writer, sequence);
                    }

                    break;
                case AmqpBodyKind.AmqpValue:
                    WriteDescriptor(writer, AmqpValueCode);
                    WriteValue(writer, body.Value);
                    break;
                case AmqpBodyKind.None:
                    break;
                default:
                    throw new InvalidDataException($"Unknown AMQP body kind '{body.Kind}'.");
            }
        }

        if (content.Footer is { } footer)
        {
            WriteMapSection(writer, FooterCode, footer.Entries);
        }

        if (writer.WrittenCount > AmqpMessageCodec.MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        return writer.WrittenSpan.ToArray();
    }

    private static ReadOnlySpan<byte> SequenceNumberKeyBytes => "x-opt-sequence-number"u8;
    private static ReadOnlySpan<byte> EnqueuedTimeKeyBytes => "x-opt-enqueued-time"u8;
    private static ReadOnlySpan<byte> LockedUntilKeyBytes => "x-opt-locked-until"u8;
    private static ReadOnlySpan<byte> MessageStateKeyBytes => "x-opt-message-state"u8;

    /// <summary>
    /// Writes a canonical AMQP delivery Header section (all 5 fields, always ending
    /// with delivery-count) directly into a caller-provided buffer (at least 20 bytes).
    /// </summary>
    internal static int WriteDeliveryHeader(
        Span<byte> destination,
        bool? durable,
        byte? priority,
        uint? ttl,
        bool? firstAcquirer,
        uint deliveryCount)
    {
        destination[0] = Described;
        destination[1] = SmallULong;
        destination[2] = (byte)HeaderCode;
        destination[3] = List8;
        // destination[4] = size (1 + bodyLen), filled below
        destination[5] = 5;
        int pos = 6;

        // Field 0: durable
        destination[pos++] = durable is { } d ? (d ? BooleanTrue : BooleanFalse) : Null;

        // Field 1: priority
        if (priority is { } p)
        {
            destination[pos++] = UByte;
            destination[pos++] = p;
        }
        else
        {
            destination[pos++] = Null;
        }

        // Field 2: ttl
        if (ttl is { } t)
        {
            pos = WriteUIntSpan(destination, pos, t);
        }
        else
        {
            destination[pos++] = Null;
        }

        // Field 3: first-acquirer
        destination[pos++] = firstAcquirer is { } fa ? (fa ? BooleanTrue : BooleanFalse) : Null;

        // Field 4: delivery-count (always present)
        pos = WriteUIntSpan(destination, pos, deliveryCount);

        destination[4] = (byte)(1 + (pos - 6));
        return pos;
    }

    /// <summary>
    /// Writes the broker-only delivery MessageAnnotations map section directly into a
    /// caller-provided buffer (at least 160 bytes) when the stored message has no
    /// pre-existing MessageAnnotations section.
    /// </summary>
    internal static int WriteDeliveryMessageAnnotations(
        Span<byte> destination,
        long sequenceNumber,
        DateTime enqueuedTimeUtc,
        DateTime? lockedUntilUtc,
        int wireState)
    {
        destination[0] = Described;
        destination[1] = SmallULong;
        destination[2] = (byte)MessageAnnotationsCode;
        destination[3] = Map8;
        // destination[4] = size (1 + bodyLen), filled below
        destination[5] = lockedUntilUtc.HasValue ? (byte)8 : (byte)6;
        int pos = 6;

        // x-opt-sequence-number -> long
        pos = WriteAsciiSymbolSpan(destination, pos, SequenceNumberKeyBytes);
        pos = WriteLongSpan(destination, pos, sequenceNumber);

        // x-opt-enqueued-time -> timestamp
        pos = WriteAsciiSymbolSpan(destination, pos, EnqueuedTimeKeyBytes);
        pos = WriteTimestampSpan(destination, pos, enqueuedTimeUtc);

        // x-opt-locked-until -> timestamp (optional)
        if (lockedUntilUtc is { } locked)
        {
            pos = WriteAsciiSymbolSpan(destination, pos, LockedUntilKeyBytes);
            pos = WriteTimestampSpan(destination, pos, locked);
        }

        // x-opt-message-state -> int
        pos = WriteAsciiSymbolSpan(destination, pos, MessageStateKeyBytes);
        pos = WriteIntSpan(destination, pos, wireState);

        destination[4] = (byte)(1 + (pos - 6));
        return pos;
    }

    private static int WriteAsciiSymbolSpan(Span<byte> destination, int pos, ReadOnlySpan<byte> ascii)
    {
        destination[pos++] = Symbol8;
        destination[pos++] = (byte)ascii.Length;
        ascii.CopyTo(destination[pos..]);
        return pos + ascii.Length;
    }

    private static int WriteUIntSpan(Span<byte> destination, int pos, uint value)
    {
        if (value == 0)
        {
            destination[pos++] = UInt0;
        }
        else if (value <= byte.MaxValue)
        {
            destination[pos++] = SmallUInt;
            destination[pos++] = (byte)value;
        }
        else
        {
            destination[pos++] = UInt;
            BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(pos, 4), value);
            pos += 4;
        }

        return pos;
    }

    private static int WriteIntSpan(Span<byte> destination, int pos, int value)
    {
        if (value is >= sbyte.MinValue and <= sbyte.MaxValue)
        {
            destination[pos++] = SmallInt;
            destination[pos++] = unchecked((byte)(sbyte)value);
        }
        else
        {
            destination[pos++] = Int;
            BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(pos, 4), unchecked((uint)value));
            pos += 4;
        }

        return pos;
    }

    private static int WriteLongSpan(Span<byte> destination, int pos, long value)
    {
        if (value is >= sbyte.MinValue and <= sbyte.MaxValue)
        {
            destination[pos++] = SmallLong;
            destination[pos++] = unchecked((byte)(sbyte)value);
        }
        else
        {
            destination[pos++] = Long;
            BinaryPrimitives.WriteUInt64BigEndian(destination.Slice(pos, 8), unchecked((ulong)value));
            pos += 8;
        }

        return pos;
    }

    private static int WriteTimestampSpan(Span<byte> destination, int pos, DateTime value)
    {
        destination[pos++] = TimeStamp;
        BinaryPrimitives.WriteUInt64BigEndian(destination.Slice(pos, 8), unchecked((ulong)ToMilliseconds(value)));
        return pos + 8;
    }

    public static void WriteHeader(IBufferWriter<byte> writer, AmqpHeader header)
    {
        int fieldCount = HighestHeaderField(header) + 1;
        var fields = new object?[fieldCount];
        if (fieldCount > 0)
        {
            fields[0] = header.Durable;
        }
        if (fieldCount > 1)
        {
            fields[1] = header.Priority;
        }
        if (fieldCount > 2)
        {
            fields[2] = header.Ttl;
        }
        if (fieldCount > 3)
        {
            fields[3] = header.FirstAcquirer;
        }
        if (fieldCount > 4)
        {
            fields[4] = header.DeliveryCount;
        }
        WriteDescriptor(writer, HeaderCode);
        WriteListFields(writer, fields);
    }

    public static void WriteProperties(IBufferWriter<byte> writer, AmqpProperties properties)
    {
        int fieldCount = HighestPropertyField(properties) + 1;
        var fields = new object?[fieldCount];
        if (fieldCount > 0)
        {
            fields[0] = NormalizeMessageId(properties.MessageId);
        }
        if (fieldCount > 1)
        {
            fields[1] = properties.UserId;
        }
        if (fieldCount > 2)
        {
            fields[2] = properties.To;
        }
        if (fieldCount > 3)
        {
            fields[3] = properties.Subject;
        }
        if (fieldCount > 4)
        {
            fields[4] = properties.ReplyTo;
        }
        if (fieldCount > 5)
        {
            fields[5] = NormalizeMessageId(properties.CorrelationId);
        }
        if (fieldCount > 6)
        {
            fields[6] = properties.ContentType;
        }
        if (fieldCount > 7)
        {
            fields[7] = properties.ContentEncoding;
        }
        if (fieldCount > 8)
        {
            fields[8] = properties.AbsoluteExpiryTime;
        }
        if (fieldCount > 9)
        {
            fields[9] = properties.CreationTime;
        }
        if (fieldCount > 10)
        {
            fields[10] = properties.GroupId;
        }
        if (fieldCount > 11)
        {
            fields[11] = properties.GroupSequence;
        }
        if (fieldCount > 12)
        {
            fields[12] = properties.ReplyToGroupId;
        }
        WriteDescriptor(writer, PropertiesCode);
        WriteListFields(writer, fields);
    }

    public static void WriteApplicationProperties(
        IBufferWriter<byte> writer,
        IReadOnlyDictionary<string, object?> properties)
    {
        ArgumentNullException.ThrowIfNull(properties);
        var entries = new List<KeyValuePair<object?, object?>>(properties.Count);
        foreach (KeyValuePair<string, object?> property in properties)
        {
            entries.Add(new(property.Key, property.Value));
        }

        WriteMapSection(writer, ApplicationPropertiesCode, entries);
    }

    public static void WriteMapSection(
        IBufferWriter<byte> writer,
        ulong code,
        IReadOnlyList<KeyValuePair<object?, object?>> entries)
    {
        WriteDescriptor(writer, code);
        WriteMapEntries(writer, entries);
    }

    public static void WriteDescriptor(IBufferWriter<byte> writer, ulong code)
    {
        WriteByte(writer, Described);
        WriteValue(writer, code);
    }

    public static void WriteValue(IBufferWriter<byte> writer, object? value)
    {
        switch (value)
        {
            case null:
                WriteByte(writer, Null);
                return;
            case bool flag:
                WriteByte(writer, flag ? BooleanTrue : BooleanFalse);
                return;
            case byte ubyte:
                WriteByte(writer, UByte);
                WriteByte(writer, ubyte);
                return;
            case ushort ushortValue:
                WriteByte(writer, UShort);
                WriteUInt16(writer, ushortValue);
                return;
            case uint uintValue:
                if (uintValue == 0)
                {
                    WriteByte(writer, UInt0);
                }
                else if (uintValue <= byte.MaxValue)
                {
                    WriteByte(writer, SmallUInt);
                    WriteByte(writer, (byte)uintValue);
                }
                else
                {
                    WriteByte(writer, UInt);
                    WriteUInt32(writer, uintValue);
                }

                return;
            case ulong ulongValue:
                if (ulongValue == 0)
                {
                    WriteByte(writer, ULong0);
                }
                else if (ulongValue <= byte.MaxValue)
                {
                    WriteByte(writer, SmallULong);
                    WriteByte(writer, (byte)ulongValue);
                }
                else
                {
                    WriteByte(writer, ULong);
                    WriteUInt64(writer, ulongValue);
                }

                return;
            case sbyte sbyteValue:
                WriteByte(writer, Byte);
                WriteByte(writer, unchecked((byte)sbyteValue));
                return;
            case short shortValue:
                WriteByte(writer, Short);
                WriteUInt16(writer, unchecked((ushort)shortValue));
                return;
            case int intValue:
                if (intValue is >= sbyte.MinValue and <= sbyte.MaxValue)
                {
                    WriteByte(writer, SmallInt);
                    WriteByte(writer, unchecked((byte)(sbyte)intValue));
                }
                else
                {
                    WriteByte(writer, Int);
                    WriteUInt32(writer, unchecked((uint)intValue));
                }

                return;
            case long longValue:
                if (longValue is >= sbyte.MinValue and <= sbyte.MaxValue)
                {
                    WriteByte(writer, SmallLong);
                    WriteByte(writer, unchecked((byte)(sbyte)longValue));
                }
                else
                {
                    WriteByte(writer, Long);
                    WriteUInt64(writer, unchecked((ulong)longValue));
                }

                return;
            case float floatValue:
                WriteByte(writer, Float);
                WriteUInt32(writer, BitConverter.SingleToUInt32Bits(floatValue));
                return;
            case double doubleValue:
                WriteByte(writer, Double);
                WriteUInt64(writer, BitConverter.DoubleToUInt64Bits(doubleValue));
                return;
            case char charValue:
                if (char.IsSurrogate(charValue))
                {
                    throw new InvalidDataException("An AMQP char cannot be a UTF-16 surrogate.");
                }

                WriteByte(writer, Char);
                WriteUInt32(writer, charValue);
                return;
            case DateTime dateTime:
                WriteByte(writer, TimeStamp);
                WriteUInt64(writer, unchecked((ulong)ToMilliseconds(dateTime)));
                return;
            case DateTimeOffset dateTimeOffset:
                WriteValue(
                    writer,
                    new DescribedType(
                        new AmqpSymbol(AmqpConstants.DateTimeOffsetName),
                        dateTimeOffset.UtcTicks));
                return;
            case Guid guid:
                WriteByte(writer, Uuid);
                WriteUuid(writer, guid);
                return;
            case AmqpDecimal amqpDecimal:
                byte[] decimalBytes = amqpDecimal.ToArray();
                WriteByte(writer, decimalBytes.Length switch
                {
                    4 => Decimal32,
                    8 => Decimal64,
                    16 => Decimal128,
                    _ => throw new InvalidDataException("Invalid AMQP decimal width."),
                });
                WriteBytes(writer, decimalBytes);
                return;
            case decimal decimalValue:
                WriteDecimal128(writer, decimalValue);
                return;
            case string text:
                WriteStringLike(writer, text, String8, String32, utf8: true);
                return;
            case AmqpSymbol symbol:
                if (symbol.Value is null)
                {
                    WriteByte(writer, Null);
                    return;
                }

                WriteStringLike(writer, symbol.Value, Symbol8, Symbol32, utf8: false);
                return;
            case byte[] bytes:
                WriteBytesValue(writer, bytes);
                return;
            case ArraySegment<byte> segment when segment.Array is not null:
                WriteBytesValue(writer, segment.AsSpan());
                return;
            case ArraySegment<byte>:
                WriteByte(writer, Null);
                return;
            case DescribedType described:
                WriteByte(writer, Described);
                WriteValue(writer, described.Descriptor);
                WriteValue(writer, described.Value);
                return;
            case AmqpArray array:
                WriteArray(writer, array);
                return;
            case AmqpMap map:
                WriteMap(writer, map);
                return;
            case IReadOnlyDictionary<string, object?> dictionary:
                var mapEntries = new List<KeyValuePair<object?, object?>>(dictionary.Count);
                foreach (KeyValuePair<string, object?> pair in dictionary)
                {
                    mapEntries.Add(new(pair.Key, pair.Value));
                }

                WriteMapEntries(writer, mapEntries);
                return;
            case IList list:
                var items = new List<object?>(list.Count);
                foreach (object? item in list)
                {
                    items.Add(item);
                }

                WriteList(writer, items);
                return;
            case IEnumerable<object?> enumerable:
                WriteList(writer, [.. enumerable]);
                return;
            default:
                throw new InvalidDataException($"Unsupported AMQP value type '{value.GetType().Name}'.");
        }

    }

    private static object? NormalizeMessageId(object? value) => value switch
    {
        null or string or ulong or Guid or byte[] => value,
        ArraySegment<byte> segment => segment.Array is null ? null : segment.AsSpan().ToArray(),
        _ => throw new InvalidDataException("Message identifiers must be string, ulong, uuid or binary."),
    };

    private static void WriteDecimal128(IBufferWriter<byte> writer, decimal value)
    {
        using var buffer = new ByteBuffer(32, true);
        AmqpCodec.EncodeDecimal(value, buffer);
        ReadOnlySpan<byte> encoded = buffer.Buffer.AsSpan(buffer.Offset, buffer.Length);
        if (encoded.Length != 17 || encoded[0] != Decimal128)
        {
            throw new InvalidDataException("Could not encode AMQP decimal128.");
        }

        WriteBytes(writer, encoded);
    }

    private static void WriteStringLike(
        IBufferWriter<byte> writer,
        string value,
        byte code8,
        byte code32,
        bool utf8)
    {
        if (!utf8)
        {
            foreach (char c in value)
            {
                if (c > 0x7f)
                {
                    throw new InvalidDataException("AMQP symbols can contain only ASCII characters.");
                }
            }
        }

        byte[] bytes = utf8 ? Utf8.GetBytes(value) : Encoding.ASCII.GetBytes(value);
        if (bytes.Length <= byte.MaxValue)
        {
            WriteByte(writer, code8);
            WriteByte(writer, (byte)bytes.Length);
        }
        else
        {
            WriteByte(writer, code32);
            WriteUInt32(writer, (uint)bytes.Length);
        }

        WriteBytes(writer, bytes);
    }

    private static void WriteBytesValue(IBufferWriter<byte> writer, ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length <= byte.MaxValue)
        {
            WriteByte(writer, Binary8);
            WriteByte(writer, (byte)bytes.Length);
        }
        else
        {
            WriteByte(writer, Binary32);
            WriteUInt32(writer, (uint)bytes.Length);
        }

        WriteBytes(writer, bytes);
    }

    private static void WriteList(IBufferWriter<byte> writer, IReadOnlyList<object?> items)
    {
        if (items.Count == 0)
        {
            WriteByte(writer, List0);
            return;
        }

        var body = new ArrayBufferWriter<byte>();
        foreach (object? item in items)
        {
            WriteValue(body, item);
        }

        WriteListBody(writer, items.Count, body.WrittenSpan, allowWidthChoice: true);
    }

    private static void WriteListFields(IBufferWriter<byte> writer, object?[] fields)
    {
        if (fields.Length == 0)
        {
            WriteByte(writer, List0);
            return;
        }

        var body = new ArrayBufferWriter<byte>();
        foreach (object? field in fields)
        {
            WriteValue(body, field);
        }

        WriteListBody(writer, fields.Length, body.WrittenSpan, allowWidthChoice: true);
    }

    private static void WriteListBody(
        IBufferWriter<byte> writer,
        int count,
        ReadOnlySpan<byte> body,
        bool allowWidthChoice)
    {
        int size8 = 1 + body.Length;
        if (allowWidthChoice && size8 <= byte.MaxValue && count <= byte.MaxValue)
        {
            WriteByte(writer, List8);
            WriteByte(writer, (byte)size8);
            WriteByte(writer, (byte)count);
            WriteBytes(writer, body);
            return;
        }

        if (!allowWidthChoice && size8 > byte.MaxValue)
        {
            throw new InvalidDataException("AMQP list8 element does not fit in one byte.");
        }

        WriteByte(writer, List32);
        WriteUInt32(writer, (uint)(4 + body.Length));
        WriteUInt32(writer, (uint)count);
        WriteBytes(writer, body);
    }

    private static void WriteMap(IBufferWriter<byte> writer, AmqpMap map)
    {
        var entries = new List<KeyValuePair<object?, object?>>(map.Count);
        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            entries.Add(new(pair.Key.Key, pair.Value));
        }

        WriteMapEntries(writer, entries);
    }

    private static void WriteMapEntries(
        IBufferWriter<byte> writer,
        IReadOnlyList<KeyValuePair<object?, object?>> entries)
    {
        var body = new ArrayBufferWriter<byte>();
        foreach (KeyValuePair<object?, object?> entry in entries)
        {
            WriteValue(body, entry.Key);
            WriteValue(body, entry.Value);
        }

        int count = entries.Count * 2;
        WriteMapBody(writer, count, body.WrittenSpan, allowWidthChoice: true);
    }

    private static void WriteMapBody(
        IBufferWriter<byte> writer,
        int count,
        ReadOnlySpan<byte> body,
        bool allowWidthChoice)
    {
        if (count > int.MaxValue)
        {
            throw new InvalidDataException("AMQP map has too many entries.");
        }

        int size8 = 1 + body.Length;
        if (allowWidthChoice && size8 <= byte.MaxValue && count <= byte.MaxValue)
        {
            WriteByte(writer, Map8);
            WriteByte(writer, (byte)size8);
            WriteByte(writer, (byte)count);
            WriteBytes(writer, body);
            return;
        }

        if (!allowWidthChoice && size8 > byte.MaxValue)
        {
            throw new InvalidDataException("AMQP map8 element does not fit in one byte.");
        }

        WriteByte(writer, Map32);
        WriteUInt32(writer, (uint)(4 + body.Length));
        WriteUInt32(writer, (uint)count);
        WriteBytes(writer, body);
    }

    private static void WriteArray(IBufferWriter<byte> writer, AmqpArray array)
    {
        var constructor = new ArrayBufferWriter<byte>();
        if (array.ElementDescriptor is { } descriptor)
        {
            WriteByte(constructor, Described);
            WriteValue(constructor, descriptor);
        }

        WriteByte(constructor, array.ElementFormatCode);
        var body = new ArrayBufferWriter<byte>();
        WriteBytes(body, constructor.WrittenSpan);
        foreach (object? item in array.Items)
        {
            WriteArrayElement(body, array.ElementFormatCode, item);
        }

        int count = array.Count;
        int size8 = 1 + body.WrittenCount;
        if (size8 <= byte.MaxValue && count <= byte.MaxValue)
        {
            WriteByte(writer, Array8);
            WriteByte(writer, (byte)size8);
            WriteByte(writer, (byte)count);
            WriteBytes(writer, body.WrittenSpan);
            return;
        }

        WriteByte(writer, Array32);
        WriteUInt32(writer, (uint)(4 + body.WrittenCount));
        WriteUInt32(writer, (uint)count);
        WriteBytes(writer, body.WrittenSpan);
    }

    private static void WriteArrayElement(IBufferWriter<byte> writer, byte formatCode, object? value)
    {
        switch (formatCode)
        {
            case Boolean:
                WriteByte(writer, Convert.ToBoolean(value, CultureInfo.InvariantCulture) ? (byte)1 : (byte)0);
                return;
            case BooleanTrue:
                if (value is not true)
                {
                    throw new InvalidDataException("AMQP boolean array element does not match its constructor.");
                }
                return;
            case BooleanFalse:
                if (value is not false)
                {
                    throw new InvalidDataException("AMQP boolean array element does not match its constructor.");
                }
                return;
            case UByte:
                WriteByte(writer, Convert.ToByte(value, CultureInfo.InvariantCulture));
                return;
            case Byte:
                WriteByte(writer, unchecked((byte)Convert.ToSByte(value, CultureInfo.InvariantCulture)));
                return;
            case SmallUInt:
                WriteByte(writer, unchecked((byte)Convert.ToUInt32(value, CultureInfo.InvariantCulture)));
                return;
            case UInt:
                WriteUInt32(writer, Convert.ToUInt32(value, CultureInfo.InvariantCulture));
                return;
            case UInt0:
                if (Convert.ToUInt32(value, CultureInfo.InvariantCulture) != 0)
                {
                    throw new InvalidDataException("AMQP uint0 array element must be zero.");
                }
                return;
            case UShort:
                WriteUInt16(writer, Convert.ToUInt16(value, CultureInfo.InvariantCulture));
                return;
            case SmallULong:
                WriteByte(writer, unchecked((byte)Convert.ToUInt64(value, CultureInfo.InvariantCulture)));
                return;
            case ULong:
                WriteUInt64(writer, Convert.ToUInt64(value, CultureInfo.InvariantCulture));
                return;
            case ULong0:
                if (Convert.ToUInt64(value, CultureInfo.InvariantCulture) != 0)
                {
                    throw new InvalidDataException("AMQP ulong0 array element must be zero.");
                }
                return;
            case Short:
                WriteUInt16(writer, unchecked((ushort)Convert.ToInt16(value, CultureInfo.InvariantCulture)));
                return;
            case SmallInt:
                WriteByte(writer, unchecked((byte)(sbyte)Convert.ToInt32(value, CultureInfo.InvariantCulture)));
                return;
            case Int:
                WriteUInt32(writer, unchecked((uint)Convert.ToInt32(value, CultureInfo.InvariantCulture)));
                return;
            case SmallLong:
                WriteByte(writer, unchecked((byte)(sbyte)Convert.ToInt64(value, CultureInfo.InvariantCulture)));
                return;
            case Long:
                WriteUInt64(writer, unchecked((ulong)Convert.ToInt64(value, CultureInfo.InvariantCulture)));
                return;
            case Float:
                WriteUInt32(writer, BitConverter.SingleToUInt32Bits(Convert.ToSingle(value, CultureInfo.InvariantCulture)));
                return;
            case Double:
                WriteUInt64(writer, BitConverter.DoubleToUInt64Bits(Convert.ToDouble(value, CultureInfo.InvariantCulture)));
                return;
            case Char:
                char charValue = value is char c ? c : throw new InvalidDataException("AMQP char array element must be a char.");
                if (char.IsSurrogate(charValue))
                {
                    throw new InvalidDataException("An AMQP char cannot be a UTF-16 surrogate.");
                }
                WriteUInt32(writer, charValue);
                return;
            case TimeStamp:
                WriteUInt64(writer, unchecked((ulong)ToMilliseconds(value switch
                {
                    DateTime dt => dt,
                    DateTimeOffset dto => dto.UtcDateTime,
                    _ => throw new InvalidDataException("AMQP timestamp array element must be a DateTime."),
                })));
                return;
            case Uuid:
                WriteUuid(writer, value is Guid guid ? guid : throw new InvalidDataException("AMQP uuid array element must be a Guid."));
                return;
            case Decimal32:
            case Decimal64:
            case Decimal128:
                byte[] decimalBytes = GetDecimalBytes(value, formatCode);
                WriteBytes(writer, decimalBytes);
                return;
            case Binary8:
            case Binary32:
                byte[] binary = value switch
                {
                    byte[] bytes => bytes,
                    ArraySegment<byte> segment => [.. segment],
                    _ => throw new InvalidDataException("AMQP binary array element must be binary."),
                };
                WriteFixedLength(writer, formatCode == Binary8 ? 1 : 4, binary.Length);
                WriteBytes(writer, binary);
                return;
            case String8:
            case String32:
                string text = value as string ?? throw new InvalidDataException("AMQP string array element must be a string.");
                byte[] textBytes = Utf8.GetBytes(text);
                WriteFixedLength(writer, formatCode == String8 ? 1 : 4, textBytes.Length);
                WriteBytes(writer, textBytes);
                return;
            case Symbol8:
            case Symbol32:
                string symbolText = value switch
                {
                    AmqpSymbol symbol when symbol.Value is not null => symbol.Value,
                    string stringSymbol => stringSymbol,
                    _ => throw new InvalidDataException("AMQP symbol array element must be a symbol."),
                };
                foreach (char ch in symbolText)
                {
                    if (ch > 0x7f)
                    {
                        throw new InvalidDataException("AMQP symbols can contain only ASCII characters.");
                    }
                }

                byte[] symbolBytes = Encoding.ASCII.GetBytes(symbolText);
                WriteFixedLength(writer, formatCode == Symbol8 ? 1 : 4, symbolBytes.Length);
                WriteBytes(writer, symbolBytes);
                return;
            case List0:
                if (value is ICollection { Count: > 0 })
                {
                    throw new InvalidDataException("AMQP list0 array element must be empty.");
                }

                return;
            case List8:
            case List32:
                WriteListElement(writer, formatCode, value);
                return;
            case Map8:
            case Map32:
                WriteMapElement(writer, formatCode, value);
                return;
            case Array8:
            case Array32:
                WriteArrayElementNested(writer, formatCode, value);
                return;
            default:
                throw new InvalidDataException($"Unsupported AMQP array element format code 0x{formatCode:X2}.");
        }
    }

    private static byte[] GetDecimalBytes(object? value, byte formatCode)
    {
        byte[] expectedWidth = formatCode switch
        {
            Decimal32 => new byte[4],
            Decimal64 => new byte[8],
            Decimal128 => new byte[16],
            _ => throw new InvalidDataException("Invalid AMQP decimal format code."),
        };

        if (value is AmqpDecimal decimalValue)
        {
            byte[] bytes = decimalValue.ToArray();
            if (bytes.Length != expectedWidth.Length)
            {
                throw new InvalidDataException("AMQP decimal width does not match its array constructor.");
            }

            return bytes;
        }

        if (value is decimal standard && formatCode == Decimal128)
        {
            var encoded = new ArrayBufferWriter<byte>();
            WriteDecimal128(encoded, standard);
            return encoded.WrittenSpan[1..].ToArray();
        }

        throw new InvalidDataException("AMQP decimal array element must be an AmqpDecimal of matching width.");
    }

    private static void WriteListElement(IBufferWriter<byte> writer, byte formatCode, object? value)
    {
        IReadOnlyList<object?> items = value switch
        {
            IReadOnlyList<object?> list => list,
            IList list => [.. list.Cast<object?>()],
            _ => throw new InvalidDataException("AMQP list array element must be a list."),
        };

        var body = new ArrayBufferWriter<byte>();
        foreach (object? item in items)
        {
            WriteValue(body, item);
        }

        if (formatCode == List8)
        {
            if (body.WrittenCount + 1 > byte.MaxValue || items.Count > byte.MaxValue)
            {
                throw new InvalidDataException("AMQP list8 array element is too large.");
            }

            WriteByte(writer, (byte)(body.WrittenCount + 1));
            WriteByte(writer, (byte)items.Count);
            WriteBytes(writer, body.WrittenSpan);
            return;
        }

        WriteUInt32(writer, (uint)(body.WrittenCount + 4));
        WriteUInt32(writer, (uint)items.Count);
        WriteBytes(writer, body.WrittenSpan);
    }

    private static void WriteMapElement(IBufferWriter<byte> writer, byte formatCode, object? value)
    {
        IReadOnlyList<KeyValuePair<object?, object?>> entries = value switch
        {
            AmqpMap map => [.. map.Select(pair => new KeyValuePair<object?, object?>(pair.Key.Key, pair.Value))],
            IReadOnlyDictionary<string, object?> dictionary => [.. dictionary.Select(pair => new KeyValuePair<object?, object?>(pair.Key, pair.Value))],
            _ => throw new InvalidDataException("AMQP map array element must be a map."),
        };

        var body = new ArrayBufferWriter<byte>();
        foreach (KeyValuePair<object?, object?> entry in entries)
        {
            WriteValue(body, entry.Key);
            WriteValue(body, entry.Value);
        }

        if (formatCode == Map8)
        {
            if (body.WrittenCount + 1 > byte.MaxValue || entries.Count * 2 > byte.MaxValue)
            {
                throw new InvalidDataException("AMQP map8 array element is too large.");
            }

            WriteByte(writer, (byte)(body.WrittenCount + 1));
            WriteByte(writer, (byte)(entries.Count * 2));
            WriteBytes(writer, body.WrittenSpan);
            return;
        }

        WriteUInt32(writer, (uint)(body.WrittenCount + 4));
        WriteUInt32(writer, (uint)(entries.Count * 2));
        WriteBytes(writer, body.WrittenSpan);
    }

    private static void WriteArrayElementNested(IBufferWriter<byte> writer, byte formatCode, object? value)
    {
        if (value is not AmqpArray array)
        {
            throw new InvalidDataException("AMQP array array element must be an AmqpArray.");
        }

        var constructor = new ArrayBufferWriter<byte>();
        if (array.ElementDescriptor is { } descriptor)
        {
            WriteByte(constructor, Described);
            WriteValue(constructor, descriptor);
        }

        WriteByte(constructor, array.ElementFormatCode);
        var body = new ArrayBufferWriter<byte>();
        WriteBytes(body, constructor.WrittenSpan);
        foreach (object? item in array.Items)
        {
            WriteArrayElement(body, array.ElementFormatCode, item);
        }

        if (formatCode == Array8)
        {
            if (body.WrittenCount + 1 > byte.MaxValue || array.Count > byte.MaxValue)
            {
                throw new InvalidDataException("AMQP array8 array element is too large.");
            }

            WriteByte(writer, (byte)(body.WrittenCount + 1));
            WriteByte(writer, (byte)array.Count);
            WriteBytes(writer, body.WrittenSpan);
            return;
        }

        WriteUInt32(writer, (uint)(body.WrittenCount + 4));
        WriteUInt32(writer, (uint)array.Count);
        WriteBytes(writer, body.WrittenSpan);
    }

    private static void WriteFixedLength(IBufferWriter<byte> writer, int width, int length)
    {
        if (width == 1)
        {
            if (length > byte.MaxValue)
            {
                throw new InvalidDataException("AMQP value does not fit in a one-byte length.");
            }

            WriteByte(writer, (byte)length);
            return;
        }

        WriteUInt32(writer, (uint)length);
    }

    private static int HighestHeaderField(AmqpHeader header)
    {
        int highest = -1;
        if (header.Durable.HasValue)
        {
            highest = 0;
        }
        if (header.Priority.HasValue)
        {
            highest = Math.Max(highest, 1);
        }
        if (header.Ttl.HasValue)
        {
            highest = Math.Max(highest, 2);
        }
        if (header.FirstAcquirer.HasValue)
        {
            highest = Math.Max(highest, 3);
        }
        if (header.DeliveryCount.HasValue)
        {
            highest = Math.Max(highest, 4);
        }
        for (int index = 0; index < 5; index++)
        {
            if (header.HasField(index))
            {
                highest = Math.Max(highest, index);
            }
        }

        return highest;
    }

    private static int HighestPropertyField(AmqpProperties properties)
    {
        int highest = -1;
        if (properties.MessageId is not null)
        {
            highest = 0;
        }
        if (properties.UserId is not null)
        {
            highest = Math.Max(highest, 1);
        }
        if (properties.To is not null)
        {
            highest = Math.Max(highest, 2);
        }
        if (properties.Subject is not null)
        {
            highest = Math.Max(highest, 3);
        }
        if (properties.ReplyTo is not null)
        {
            highest = Math.Max(highest, 4);
        }
        if (properties.CorrelationId is not null)
        {
            highest = Math.Max(highest, 5);
        }
        if (properties.ContentType.HasValue)
        {
            highest = Math.Max(highest, 6);
        }
        if (properties.ContentEncoding.HasValue)
        {
            highest = Math.Max(highest, 7);
        }
        if (properties.AbsoluteExpiryTime.HasValue)
        {
            highest = Math.Max(highest, 8);
        }
        if (properties.CreationTime.HasValue)
        {
            highest = Math.Max(highest, 9);
        }
        if (properties.GroupId is not null)
        {
            highest = Math.Max(highest, 10);
        }
        if (properties.GroupSequence.HasValue)
        {
            highest = Math.Max(highest, 11);
        }
        if (properties.ReplyToGroupId is not null)
        {
            highest = Math.Max(highest, 12);
        }
        for (int index = 0; index < 13; index++)
        {
            if (properties.HasField(index))
            {
                highest = Math.Max(highest, index);
            }
        }

        return highest;
    }

    private static long ToMilliseconds(DateTime value)
    {
        DateTime utc = value.Kind switch
        {
            DateTimeKind.Utc => value,
            DateTimeKind.Local => value.ToUniversalTime(),
            _ => DateTime.SpecifyKind(value, DateTimeKind.Utc),
        };
        return (long)(utc - Epoch).TotalMilliseconds;
    }

    private static void WriteUuid(IBufferWriter<byte> writer, Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        value.TryWriteBytes(bytes);
        Span<byte> amqp = stackalloc byte[16];
        amqp[0] = bytes[3];
        amqp[1] = bytes[2];
        amqp[2] = bytes[1];
        amqp[3] = bytes[0];
        amqp[4] = bytes[5];
        amqp[5] = bytes[4];
        amqp[6] = bytes[7];
        amqp[7] = bytes[6];
        bytes[8..16].CopyTo(amqp[8..16]);
        WriteBytes(writer, amqp);
    }

    private static void WriteByte(IBufferWriter<byte> writer, byte value)
    {
        Span<byte> span = writer.GetSpan(1);
        span[0] = value;
        writer.Advance(1);
    }

    private static void WriteUInt16(IBufferWriter<byte> writer, ushort value)
    {
        Span<byte> span = writer.GetSpan(2);
        BinaryPrimitives.WriteUInt16BigEndian(span, value);
        writer.Advance(2);
    }

    private static void WriteUInt32(IBufferWriter<byte> writer, uint value)
    {
        Span<byte> span = writer.GetSpan(4);
        BinaryPrimitives.WriteUInt32BigEndian(span, value);
        writer.Advance(4);
    }

    private static void WriteUInt64(IBufferWriter<byte> writer, ulong value)
    {
        Span<byte> span = writer.GetSpan(8);
        BinaryPrimitives.WriteUInt64BigEndian(span, value);
        writer.Advance(8);
    }

    private static void WriteBytes(IBufferWriter<byte> writer, ReadOnlySpan<byte> bytes)
    {
        if (bytes.IsEmpty)
        {
            return;
        }

        Span<byte> span = writer.GetSpan(bytes.Length);
        bytes.CopyTo(span);
        writer.Advance(bytes.Length);
    }
}
