using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using Microsoft.Azure.Amqp.Encoding;

namespace ServiceBusLite.Native.Codec;

/// <summary>
/// Bounded AMQP 1.0 primitive value decoder. It deliberately never trusts a
/// declared collection count or size until it has been checked against the
/// remaining payload and a zero-width element budget.
/// </summary>
internal ref struct AmqpDecoder
{
    private const int MaxDepth = 64;
    private const int MaxZeroWidthElements = 64 * 1024;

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

    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private static readonly long MaxDateTimeMilliseconds = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();
    private static readonly long MinDateTimeMilliseconds = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();

    private readonly ReadOnlySpan<byte> _data;
    private int _position;
    private int _zeroWidthElements;

    public AmqpDecoder(ReadOnlySpan<byte> data)
    {
        _data = data;
        _position = 0;
        _zeroWidthElements = 0;
    }

    public int Position => _position;

    public int Remaining => _data.Length - _position;

    public byte PeekFormatCode()
    {
        Require(1);
        return _data[_position];
    }

    public byte ReadFormatCode()
    {
        Require(1);
        return _data[_position++];
    }

    public void SkipValue(int depth = 0)
    {
        if (depth > MaxDepth)
        {
            Fail("AMQP value nesting exceeds the supported depth.");
        }

        byte formatCode = ReadFormatCode();
        if (formatCode == Described)
        {
            SkipValue(depth + 1);
            SkipValue(depth + 1);
            return;
        }

        switch (formatCode)
        {
            case Null:
            case BooleanTrue:
            case BooleanFalse:
            case UInt0:
            case ULong0:
            case List0:
                return;
            case UByte:
            case Byte:
            case SmallUInt:
            case SmallULong:
            case SmallInt:
            case SmallLong:
            case Boolean:
                Require(1);
                _position += 1;
                return;
            case UShort:
            case Short:
                Require(2);
                _position += 2;
                return;
            case UInt:
            case Int:
            case Float:
            case Char:
            case Decimal32:
                Require(4);
                _position += 4;
                return;
            case ULong:
            case Long:
            case Double:
            case TimeStamp:
            case Decimal64:
                Require(8);
                _position += 8;
                return;
            case Decimal128:
            case Uuid:
                Require(16);
                _position += 16;
                return;
            case Binary8:
            case String8:
            case Symbol8:
            case List8:
            case Map8:
            case Array8:
                {
                    int size = ReadByte();
                    Require(size);
                    _position += size;
                    return;
                }
            case Binary32:
            case String32:
            case Symbol32:
            case List32:
            case Map32:
            case Array32:
                {
                    int size = ReadLength32();
                    Require(size);
                    _position += size;
                    return;
                }
            default:
                Fail($"Unsupported AMQP format code 0x{formatCode:X2}.");
                return;
        }
    }

    public bool TryReadStringSpan(out ReadOnlySpan<byte> utf8Bytes)
    {
        byte formatCode = PeekFormatCode();
        if (formatCode == String8)
        {
            _position++;
            int length = ReadByte();
            Require(length);
            utf8Bytes = _data.Slice(_position, length);
            _position += length;
            return true;
        }

        if (formatCode == String32)
        {
            _position++;
            int length = ReadLength32();
            Require(length);
            utf8Bytes = _data.Slice(_position, length);
            _position += length;
            return true;
        }

        utf8Bytes = default;
        return false;
    }

    public ReadOnlySpan<byte> ReadDataSpan()
    {
        int length = ReadFormatCode() switch
        {
            Null => 0,
            Binary8 => ReadByte(),
            Binary32 => ReadLength32(),
            _ => throw new InvalidDataException("AMQP data section must contain binary."),
        };
        Require(length);
        ReadOnlySpan<byte> slice = _data.Slice(_position, length);
        _position += length;
        return slice;
    }

    public bool TryReadMapHeader(out int pairCount, out int endPosition)
    {
        byte formatCode = ReadFormatCode();
        if (formatCode == Null)
        {
            pairCount = 0;
            endPosition = _position;
            return false;
        }

        ReadSizeAndCount(formatCode, Map8, Map32, out int count, out int bodyLength);
        if ((count & 1) != 0)
        {
            Fail("AMQP map has an odd item count.");
        }

        endPosition = BeginContainer(bodyLength);
        pairCount = count >> 1;
        return true;
    }

    public void VerifyContainerEnd(int endPosition) => EndContainer(endPosition);

    // Metadata-only consumers still validate the constructor and declared length.
    public void SkipData()
    {
        int length = ReadFormatCode() switch
        {
            Null => 0,
            Binary8 => ReadByte(),
            Binary32 => ReadLength32(),
            _ => throw new InvalidDataException("AMQP data section must contain binary."),
        };
        Require(length);
        _position += length;
    }

    public void SkipList()
    {
        byte code = ReadFormatCode();
        if (code == Null)
        {
            return;
        }

        if (code == List0)
        {
            TrackZeroWidth();
            return;
        }

        if (code is not (List8 or List32))
        {
            Fail("AMQP list section must be a list.");
        }

        ReadSizeAndCount(code, List8, List32, out _, out int bodyLength);
        Require(bodyLength);
        _position += bodyLength;
    }

    public void SkipMap()
    {
        byte code = ReadFormatCode();
        if (code == Null)
        {
            return;
        }

        if (code is not (Map8 or Map32))
        {
            Fail("AMQP map section must be a map.");
        }

        ReadSizeAndCount(code, Map8, Map32, out int count, out int bodyLength);
        if ((count & 1) != 0)
        {
            Fail("AMQP map has an odd item count.");
        }

        Require(bodyLength);
        _position += bodyLength;
    }

    public AmqpSectionKind ReadSectionDescriptor()
    {
        byte code = ReadFormatCode();
        if (code == SmallULong)
        {
            return SectionKindFromCode(ReadByte());
        }

        if (code == ULong)
        {
            return SectionKindFromCode(ReadUInt64());
        }

        object? descriptor = ReadValueWithFormatCode(code, null, 1);
        return descriptor switch
        {
            AmqpSymbol { Value: { } name } when TrySectionKindFromName(name, out AmqpSectionKind matched) => matched,
            _ => throw new InvalidDataException("AMQP message section has an unknown descriptor."),
        };
    }

    public AmqpMessageParser.HeaderFields ReadHeaderFields(int depth)
    {
        if (depth > MaxDepth)
        {
            Fail("AMQP value nesting exceeds the supported depth.");
        }

        byte code = ReadFormatCode();
        if (code == Null)
        {
            return default;
        }

        if (code == List0)
        {
            TrackZeroWidth();
            return default;
        }

        if (code is not (List8 or List32))
        {
            Fail("AMQP header section must be a list.");
        }

        ReadSizeAndCount(code, List8, List32, out int count, out int bodyLength);
        int end = BeginContainer(bodyLength);
        bool? durable = null;
        byte? priority = null;
        uint? ttl = null;
        bool? firstAcquirer = null;
        uint? deliveryCount = null;
        uint mask = 0;

        for (int index = 0; index < count; index++)
        {
            switch (index)
            {
                case 0:
                    durable = ReadOptionalHeaderBool(0);
                    if (durable.HasValue)
                    {
                        mask |= 1u << 0;
                    }

                    break;
                case 1:
                    priority = ReadOptionalHeaderUByte(1);
                    if (priority.HasValue)
                    {
                        mask |= 1u << 1;
                    }

                    break;
                case 2:
                    ttl = ReadOptionalHeaderUInt(2);
                    if (ttl.HasValue)
                    {
                        mask |= 1u << 2;
                    }

                    break;
                case 3:
                    firstAcquirer = ReadOptionalHeaderBool(3);
                    if (firstAcquirer.HasValue)
                    {
                        mask |= 1u << 3;
                    }

                    break;
                case 4:
                    deliveryCount = ReadOptionalHeaderUInt(4);
                    if (deliveryCount.HasValue)
                    {
                        mask |= 1u << 4;
                    }

                    break;
                default:
                    _ = ReadValue(depth + 1);
                    break;
            }
        }

        EndContainer(end);
        return new AmqpMessageParser.HeaderFields(durable, priority, ttl, firstAcquirer, deliveryCount, mask);
    }

    public Dictionary<string, object?> ReadApplicationPropertiesMap(int depth)
    {
        if (depth > MaxDepth)
        {
            Fail("AMQP value nesting exceeds the supported depth.");
        }

        byte formatCode = ReadFormatCode();
        if (formatCode == Null)
        {
            return [with(StringComparer.Ordinal)];
        }

        if (formatCode is not (Map8 or Map32))
        {
            Fail("AMQP application-properties section must be a map.");
        }

        ReadSizeAndCount(formatCode, Map8, Map32, out int count, out int bodyLength);
        if ((count & 1) != 0)
        {
            Fail("AMQP map has an odd item count.");
        }

        int end = BeginContainer(bodyLength);
        if (depth + 1 > MaxDepth && count > 0)
        {
            Fail("AMQP value nesting exceeds the supported depth.");
        }

        int initialCapacity = Math.Min(count >> 1, bodyLength >> 1);
        var result = new Dictionary<string, object?>(initialCapacity, StringComparer.Ordinal);
        for (int index = 0; index < count; index += 2)
        {
            byte keyCode = ReadFormatCode();
            string key;
            if (keyCode == String8)
            {
                key = ReadString(ReadByte());
            }
            else if (keyCode == String32)
            {
                key = ReadString(ReadLength32());
            }
            else
            {
                Fail("AMQP application-properties keys must be strings.");
                return result;
            }

            object? value = ReadValue(depth + 1);
            result[key] = value;
        }

        EndContainer(end);
        return result;
    }

    private bool? ReadOptionalHeaderBool(int fieldIndex)
    {
        byte code = ReadFormatCode();
        switch (code)
        {
            case Null:
                return null;
            case BooleanTrue:
                TrackZeroWidth();
                return true;
            case BooleanFalse:
                TrackZeroWidth();
                return false;
            case Boolean:
                return ReadByte() != 0;
            default:
                Fail($"AMQP section field {fieldIndex} has an invalid type.");
                return null;
        }
    }

    private byte? ReadOptionalHeaderUByte(int fieldIndex)
    {
        byte code = ReadFormatCode();
        switch (code)
        {
            case Null:
                return null;
            case UByte:
                return ReadByte();
            default:
                Fail($"AMQP section field {fieldIndex} has an invalid type.");
                return null;
        }
    }

    private uint? ReadOptionalHeaderUInt(int fieldIndex)
    {
        byte code = ReadFormatCode();
        switch (code)
        {
            case Null:
                return null;
            case UInt0:
                TrackZeroWidth();
                return 0u;
            case SmallUInt:
                return ReadByte();
            case UInt:
                return ReadUInt32();
            default:
                Fail($"AMQP section field {fieldIndex} has an invalid type.");
                return null;
        }
    }

    private static AmqpSectionKind SectionKindFromCode(ulong code) => code switch
    {
        0x70 => AmqpSectionKind.Header,
        0x71 => AmqpSectionKind.DeliveryAnnotations,
        0x72 => AmqpSectionKind.MessageAnnotations,
        0x73 => AmqpSectionKind.Properties,
        0x74 => AmqpSectionKind.ApplicationProperties,
        0x75 => AmqpSectionKind.Data,
        0x76 => AmqpSectionKind.AmqpSequence,
        0x77 => AmqpSectionKind.AmqpValue,
        0x78 => AmqpSectionKind.Footer,
        _ => throw new InvalidDataException("AMQP message section has an unknown descriptor."),
    };

    private static bool TrySectionKindFromName(string name, out AmqpSectionKind kind)
    {
        switch (name)
        {
            case "amqp:header:list":
                kind = AmqpSectionKind.Header;
                return true;
            case "amqp:delivery-annotations:map":
                kind = AmqpSectionKind.DeliveryAnnotations;
                return true;
            case "amqp:message-annotations:map":
                kind = AmqpSectionKind.MessageAnnotations;
                return true;
            case "amqp:properties:list":
                kind = AmqpSectionKind.Properties;
                return true;
            case "amqp:application-properties:map":
                kind = AmqpSectionKind.ApplicationProperties;
                return true;
            case "amqp:data:binary":
                kind = AmqpSectionKind.Data;
                return true;
            case "amqp:amqp-sequence:list":
                kind = AmqpSectionKind.AmqpSequence;
                return true;
            case "amqp:amqp-value:*":
                kind = AmqpSectionKind.AmqpValue;
                return true;
            case "amqp:footer:map":
                kind = AmqpSectionKind.Footer;
                return true;
            default:
                kind = default;
                return false;
        }
    }

    public object? ReadValue() => ReadValue(0);

    public object? ReadValue(int depth)
    {
        if (depth > MaxDepth)
        {
            Fail("AMQP value nesting exceeds the supported depth.");
        }

        byte formatCode = ReadFormatCode();
        return ReadValueWithFormatCode(formatCode, null, depth);
    }

    private object? ReadValueWithFormatCode(byte formatCode, object? descriptor, int depth)
    {
        if (descriptor is not null && formatCode == Described)
        {
            Fail("Nested described types in an array constructor are not supported.");
        }

        if (formatCode == Described)
        {
            object? typeDescriptor = ReadValue(depth + 1);
            object? value = ReadValue(depth + 1);
            return new DescribedType(typeDescriptor, value);
        }

        if (formatCode is BooleanTrue or BooleanFalse or UInt0 or ULong0 or List0)
        {
            TrackZeroWidth();
        }

        object? result;
        switch (formatCode)
        {
            case Null:
                result = null;
                break;
            case BooleanTrue:
                result = true;
                break;
            case BooleanFalse:
                result = false;
                break;
            case Boolean:
                result = ReadByte() != 0;
                break;
            case UInt0:
                result = 0u;
                break;
            case ULong0:
                result = 0ul;
                break;
            case UByte:
                result = ReadByte();
                break;
            case UShort:
                result = ReadUInt16();
                break;
            case UInt:
                result = ReadUInt32();
                break;
            case SmallUInt:
                result = (uint)ReadByte();
                break;
            case ULong:
                result = ReadUInt64();
                break;
            case SmallULong:
                result = (ulong)ReadByte();
                break;
            case Byte:
                result = unchecked((sbyte)ReadByte());
                break;
            case Short:
                result = unchecked((short)ReadUInt16());
                break;
            case Int:
                result = unchecked((int)ReadUInt32());
                break;
            case SmallInt:
                result = (int)unchecked((sbyte)ReadByte());
                break;
            case Long:
                result = unchecked((long)ReadUInt64());
                break;
            case SmallLong:
                result = (long)unchecked((sbyte)ReadByte());
                break;
            case Float:
                result = BitConverter.UInt32BitsToSingle(ReadUInt32());
                break;
            case Double:
                result = BitConverter.UInt64BitsToDouble(ReadUInt64());
                break;
            case Char:
                result = ReadChar();
                break;
            case TimeStamp:
                result = ReadTimestamp();
                break;
            case Uuid:
                result = ReadUuid();
                break;
            case Decimal32:
                result = new AmqpDecimal(ReadBytes(4));
                break;
            case Decimal64:
                result = new AmqpDecimal(ReadBytes(8));
                break;
            case Decimal128:
                result = new AmqpDecimal(ReadBytes(16));
                break;
            case Binary8:
                result = ReadBytes(ReadByte());
                break;
            case Binary32:
                result = ReadBytes(ReadLength32());
                break;
            case String8:
                result = ReadString(ReadByte());
                break;
            case String32:
                result = ReadString(ReadLength32());
                break;
            case Symbol8:
                result = ReadSymbol(ReadByte());
                break;
            case Symbol32:
                result = ReadSymbol(ReadLength32());
                break;
            case List0:
                result = new List<object?>();
                break;
            case List8:
            case List32:
                result = ReadList(formatCode, depth);
                break;
            case Map8:
            case Map32:
                result = ReadMap(formatCode, depth);
                break;
            case Array8:
            case Array32:
                result = ReadArray(formatCode, depth);
                break;
            default:
                Fail($"Unsupported AMQP format code 0x{formatCode:X2}.");
                result = null;
                break;
        }

        return descriptor is null ? result : new DescribedType(descriptor, result);
    }

    private List<object?> ReadList(byte formatCode, int depth)
    {
        ReadSizeAndCount(formatCode, List8, List32, out int count, out int bodyLength);
        int end = BeginContainer(bodyLength);
        var items = new List<object?>(Math.Min(count, 64));
        for (int index = 0; index < count; index++)
        {
            items.Add(ReadValue(depth + 1));
        }

        EndContainer(end);
        return items;
    }

    private AmqpMap ReadMap(byte formatCode, int depth)
    {
        ReadSizeAndCount(formatCode, Map8, Map32, out int count, out int bodyLength);
        if ((count & 1) != 0)
        {
            Fail("AMQP map has an odd item count.");
        }

        int end = BeginContainer(bodyLength);
        var map = new AmqpMap();
        for (int index = 0; index < count; index += 2)
        {
            object? key = ReadValue(depth + 1);
            object? value = ReadValue(depth + 1);
            map[new MapKey(key)] = value;
        }

        EndContainer(end);
        return map;
    }

    private AmqpArray ReadArray(byte formatCode, int depth)
    {
        ReadSizeAndCount(formatCode, Array8, Array32, out int count, out int bodyLength);
        int end = BeginContainer(bodyLength);
        byte elementFormatCode = ReadFormatCode();
        object? elementDescriptor = null;
        if (elementFormatCode == Described)
        {
            elementDescriptor = ReadValue(depth + 1);
            elementFormatCode = ReadFormatCode();
            if (elementFormatCode == Described)
            {
                Fail("Nested described array element constructors are not supported.");
            }
        }

        var items = new List<object?>(Math.Min(count, 64));
        for (int index = 0; index < count; index++)
        {
            items.Add(ReadValueWithFormatCode(elementFormatCode, null, depth + 1));
        }

        EndContainer(end);
        return new AmqpArray(elementFormatCode, elementDescriptor, items);
    }

    private void ReadSizeAndCount(byte formatCode, byte code8, byte code32, out int count, out int bodyLength)
    {
        if (formatCode == code8)
        {
            int size = ReadByte();
            count = ReadByte();
            if (size < 1)
            {
                Fail("AMQP collection size is smaller than its count field.");
            }

            bodyLength = size - 1;
            return;
        }

        if (formatCode == code32)
        {
            uint rawSize = ReadUInt32();
            uint rawCount = ReadUInt32();
            if (rawSize < 4 || rawSize > int.MaxValue || rawCount > int.MaxValue)
            {
                Fail("AMQP collection size or count is out of range.");
            }

            count = (int)rawCount;
            bodyLength = unchecked((int)rawSize) - 4;
            return;
        }

        Fail($"Invalid AMQP collection format code 0x{formatCode:X2}.");
        count = 0;
        bodyLength = 0;
    }

    private int BeginContainer(int bodyLength)
    {
        if (bodyLength < 0 || bodyLength > Remaining)
        {
            Fail("AMQP collection size exceeds the remaining message.");
        }

        return _position + bodyLength;
    }

    private void EndContainer(int end)
    {
        if (_position != end)
        {
            Fail("AMQP collection size does not match its contents.");
        }
    }

    private char ReadChar()
    {
        int value = unchecked((int)ReadUInt32());
        if (!Rune.IsValid(value) || value is >= 0xD800 and <= 0xDFFF)
        {
            Fail("AMQP char is not a single valid Unicode scalar value.");
        }

        string text = char.ConvertFromUtf32(value);
        if (text.Length != 1)
        {
            Fail("AMQP char is not a single UTF-16 code unit.");
        }

        return text[0];
    }

    private DateTime ReadTimestamp()
    {
        long milliseconds = unchecked((long)ReadUInt64());
        return DateTimeOffset.FromUnixTimeMilliseconds(
            Math.Clamp(milliseconds, MinDateTimeMilliseconds, MaxDateTimeMilliseconds)).UtcDateTime;
    }

    private Guid ReadUuid()
    {
        ReadOnlySpan<byte> bytes = ReadBytes(16).AsSpan();
        uint a = BinaryPrimitives.ReadUInt32BigEndian(bytes);
        ushort b = BinaryPrimitives.ReadUInt16BigEndian(bytes[4..]);
        ushort c = BinaryPrimitives.ReadUInt16BigEndian(bytes[6..]);
        return new Guid(
            unchecked((int)a),
            unchecked((short)b),
            unchecked((short)c),
            bytes[8],
            bytes[9],
            bytes[10],
            bytes[11],
            bytes[12],
            bytes[13],
            bytes[14],
            bytes[15]);
    }

    private string ReadString(int length)
    {
        Require(length);
        ReadOnlySpan<byte> bytes = _data.Slice(_position, length);
        _position += length;
        try
        {
            return StrictUtf8.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            Fail("AMQP string is not valid UTF-8.");
            return string.Empty;
        }
    }

    private AmqpSymbol ReadSymbol(int length)
    {
        Require(length);
        ReadOnlySpan<byte> bytes = _data.Slice(_position, length);
        _position += length;
        foreach (byte value in bytes)
        {
            if (value > 0x7f)
            {
                Fail("AMQP symbol contains a non-ASCII byte.");
            }
        }

        return new AmqpSymbol(Encoding.ASCII.GetString(bytes));
    }

    private int ReadLength32()
    {
        uint length = ReadUInt32();
        if (length > int.MaxValue)
        {
            Fail("AMQP value length is out of range.");
        }

        return (int)length;
    }

    private byte[] ReadBytes(int length)
    {
        Require(length);
        byte[] result = _data.Slice(_position, length).ToArray();
        _position += length;
        return result;
    }

    private byte ReadByte()
    {
        Require(1);
        return _data[_position++];
    }

    private ushort ReadUInt16()
    {
        Require(2);
        ushort value = BinaryPrimitives.ReadUInt16BigEndian(_data.Slice(_position, 2));
        _position += 2;
        return value;
    }

    private uint ReadUInt32()
    {
        Require(4);
        uint value = BinaryPrimitives.ReadUInt32BigEndian(_data.Slice(_position, 4));
        _position += 4;
        return value;
    }

    private ulong ReadUInt64()
    {
        Require(8);
        ulong value = BinaryPrimitives.ReadUInt64BigEndian(_data.Slice(_position, 8));
        _position += 8;
        return value;
    }

    private void TrackZeroWidth()
    {
        if (++_zeroWidthElements > MaxZeroWidthElements)
        {
            Fail("AMQP message contains too many zero-width elements.");
        }
    }

    private void Require(int count)
    {
        if (count < 0 || count > Remaining)
        {
            Fail("AMQP message is truncated.");
        }
    }

    private static void Fail(string message) => throw new InvalidDataException(message);
}
