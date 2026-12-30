using Microsoft.Azure.Amqp.Encoding;

namespace ServiceBusLite.Native.Codec;

/// <summary>Parses and strictly validates one AMQP 1.0 message.</summary>
internal static class AmqpMessageParser
{
    private const byte Described = 0x00;

    private static readonly Dictionary<string, AmqpSectionKind> SectionsByName = new(StringComparer.Ordinal)
    {
        ["amqp:header:list"] = AmqpSectionKind.Header,
        ["amqp:delivery-annotations:map"] = AmqpSectionKind.DeliveryAnnotations,
        ["amqp:message-annotations:map"] = AmqpSectionKind.MessageAnnotations,
        ["amqp:properties:list"] = AmqpSectionKind.Properties,
        ["amqp:application-properties:map"] = AmqpSectionKind.ApplicationProperties,
        ["amqp:data:binary"] = AmqpSectionKind.Data,
        ["amqp:amqp-sequence:list"] = AmqpSectionKind.AmqpSequence,
        ["amqp:amqp-value:*"] = AmqpSectionKind.AmqpValue,
        ["amqp:footer:map"] = AmqpSectionKind.Footer,
    };

    private static readonly Dictionary<ulong, AmqpSectionKind> SectionsByCode = new()
    {
        [0x70] = AmqpSectionKind.Header,
        [0x71] = AmqpSectionKind.DeliveryAnnotations,
        [0x72] = AmqpSectionKind.MessageAnnotations,
        [0x73] = AmqpSectionKind.Properties,
        [0x74] = AmqpSectionKind.ApplicationProperties,
        [0x75] = AmqpSectionKind.Data,
        [0x76] = AmqpSectionKind.AmqpSequence,
        [0x77] = AmqpSectionKind.AmqpValue,
        [0x78] = AmqpSectionKind.Footer,
    };

    public static AmqpEnvelope Parse(ReadOnlyMemory<byte> ownedBytes, bool materializeData = true)
    {
        if (ownedBytes.Length > AmqpMessageCodec.MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        var decoder = new AmqpDecoder(ownedBytes.Span);
        var sections = new List<AmqpSectionSpan>();
        AmqpHeader? header = null;
        AmqpAnnotationCollection? deliveryAnnotations = null;
        AmqpAnnotationCollection? messageAnnotations = null;
        AmqpProperties? properties = null;
        Dictionary<string, object?>? applicationProperties = null;
        AmqpAnnotationCollection? footer = null;

        AmqpBodyKind bodyKind = AmqpBodyKind.None;
        var dataSections = new List<byte[]>();
        var sequences = new List<IReadOnlyList<object?>>();
        object? valueBody = null;

        int rank = -1;
        while (decoder.Remaining > 0)
        {
            int start = decoder.Position;
            var kind = ReadSectionKind(ref decoder);
            ValidateSectionOrder(kind, ref rank, ref bodyKind);
            if (!materializeData && kind == AmqpSectionKind.Data)
            {
                decoder.SkipData();
                sections.Add(new AmqpSectionSpan(kind, start, decoder.Position - start));
                continue;
            }

            object? value = decoder.ReadValue(1);
            int end = decoder.Position;
            sections.Add(new AmqpSectionSpan(kind, start, end - start));

            switch (kind)
            {
                case AmqpSectionKind.Header:
                    header = ParseHeader(value);
                    break;
                case AmqpSectionKind.DeliveryAnnotations:
                    deliveryAnnotations = ParseAnnotations(value);
                    break;
                case AmqpSectionKind.MessageAnnotations:
                    messageAnnotations = ParseAnnotations(value);
                    break;
                case AmqpSectionKind.Properties:
                    properties = ParseProperties(value);
                    break;
                case AmqpSectionKind.ApplicationProperties:
                    applicationProperties = ParseApplicationProperties(value);
                    break;
                case AmqpSectionKind.Data:
                    byte[] data = value switch
                    {
                        null => [],
                        byte[] bytes => bytes,
                        _ => throw new InvalidDataException("AMQP data section must contain binary."),
                    };
                    dataSections.Add(data);
                    break;
                case AmqpSectionKind.AmqpSequence:
                    IReadOnlyList<object?> sequence = value switch
                    {
                        null => [],
                        List<object?> list => list,
                        _ => throw new InvalidDataException("AMQP sequence section must contain a list."),
                    };
                    sequences.Add(sequence);
                    break;
                case AmqpSectionKind.AmqpValue:
                    valueBody = value;
                    break;
                case AmqpSectionKind.Footer:
                    footer = ParseAnnotations(value);
                    break;
                default:
                    throw new InvalidDataException("Unknown AMQP message section.");
            }
        }

        AmqpBody body = bodyKind switch
        {
            AmqpBodyKind.None => AmqpBody.None,
            AmqpBodyKind.Data => AmqpBody.FromOwnedData(dataSections),
            AmqpBodyKind.AmqpSequence => AmqpBody.FromOwnedSequences(sequences),
            AmqpBodyKind.AmqpValue => AmqpBody.FromValue(valueBody),
            _ => throw new InvalidDataException("Unknown AMQP body kind."),
        };

        return new AmqpEnvelope
        {
            RawBytes = ownedBytes,
            Sections = sections,
            Header = header,
            DeliveryAnnotations = deliveryAnnotations,
            MessageAnnotations = messageAnnotations,
            Properties = properties,
            ApplicationProperties = applicationProperties is null
                ? null
                : new Dictionary<string, object?>(applicationProperties, StringComparer.Ordinal),
            Body = body,
            Footer = footer,
        };
    }

    // Stored envelopes have already passed validation. Read only the prefix: no body
    // constructor or value is decoded, including sequence and AMQP value bodies.
    internal static Dictionary<string, object?>? ReadApplicationProperties(ReadOnlySpan<byte> payload)
    {
        if (payload.Length > AmqpMessageCodec.MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        var decoder = new AmqpDecoder(payload);
        while (decoder.Remaining > 0)
        {
            switch (ReadSectionKind(ref decoder))
            {
                case AmqpSectionKind.Header:
                case AmqpSectionKind.DeliveryAnnotations:
                case AmqpSectionKind.MessageAnnotations:
                case AmqpSectionKind.Properties:
                    decoder.ReadValue(1);
                    break;
                case AmqpSectionKind.ApplicationProperties:
                    return ParseApplicationProperties(decoder.ReadValue(1));
                default:
                    return null;
            }
        }
        return null;
    }

    private static AmqpSectionKind ReadSectionKind(ref AmqpDecoder decoder)
    {
        byte marker = decoder.ReadFormatCode();
        if (marker != Described)
        {
            throw new InvalidDataException("AMQP message section does not start with a described type.");
        }

        object? descriptor = decoder.ReadValue(1);
        return descriptor switch
        {
            ulong code when SectionsByCode.TryGetValue(code, out AmqpSectionKind matched) => matched,
            AmqpSymbol symbol when symbol.Value is not null &&
                SectionsByName.TryGetValue(symbol.Value, out AmqpSectionKind matched) => matched,
            _ => throw new InvalidDataException("AMQP message section has an unknown descriptor."),
        };
    }

    private static void ValidateSectionOrder(
        AmqpSectionKind kind,
        ref int rank,
        ref AmqpBodyKind bodyKind)
    {
        int newRank = kind switch
        {
            AmqpSectionKind.Header => 0,
            AmqpSectionKind.DeliveryAnnotations => 1,
            AmqpSectionKind.MessageAnnotations => 2,
            AmqpSectionKind.Properties => 3,
            AmqpSectionKind.ApplicationProperties => 4,
            AmqpSectionKind.Data or AmqpSectionKind.AmqpSequence or AmqpSectionKind.AmqpValue => 5,
            AmqpSectionKind.Footer => 6,
            _ => throw new InvalidDataException("Unknown AMQP message section."),
        };

        if (newRank < rank)
        {
            throw new InvalidDataException("AMQP message sections are out of order.");
        }

        if (newRank == 6 && rank == 6)
        {
            throw new InvalidDataException("AMQP message contains duplicate footer sections.");
        }

        if (newRank == 5)
        {
            AmqpBodyKind newBodyKind = kind switch
            {
                AmqpSectionKind.Data => AmqpBodyKind.Data,
                AmqpSectionKind.AmqpSequence => AmqpBodyKind.AmqpSequence,
                _ => AmqpBodyKind.AmqpValue,
            };
            if (bodyKind == AmqpBodyKind.None)
            {
                bodyKind = newBodyKind;
            }
            else if (bodyKind != newBodyKind || bodyKind == AmqpBodyKind.AmqpValue)
            {
                throw new InvalidDataException("AMQP message body sections are duplicated or mixed.");
            }
        }
        else if (newRank == rank && newRank != 5)
        {
            throw new InvalidDataException("AMQP message contains duplicate sections.");
        }

        rank = newRank;
    }

    private static AmqpHeader ParseHeader(object? value)
    {
        if (value is null)
        {
            return new AmqpHeader { FieldMask = 0 };
        }

        if (value is not List<object?> fields)
        {
            throw new InvalidDataException("AMQP header section must be a list.");
        }

        int count = Math.Min(fields.Count, 5);
        uint mask = 0;
        for (int index = 0; index < count; index++)
        {
            if (fields[index] is not null)
            {
                mask |= 1u << index;
            }
        }

        return new AmqpHeader
        {
            Durable = OptionalValueField<bool>(fields, 0),
            Priority = OptionalValueField<byte>(fields, 1),
            Ttl = OptionalValueField<uint>(fields, 2),
            FirstAcquirer = OptionalValueField<bool>(fields, 3),
            DeliveryCount = OptionalValueField<uint>(fields, 4),
            FieldMask = mask,
        };
    }

    private static AmqpProperties ParseProperties(object? value)
    {
        if (value is null)
        {
            return new AmqpProperties { FieldMask = 0 };
        }

        if (value is not List<object?> fields)
        {
            throw new InvalidDataException("AMQP properties section must be a list.");
        }

        int count = Math.Min(fields.Count, 13);
        uint mask = 0;
        for (int index = 0; index < count; index++)
        {
            if (fields[index] is not null)
            {
                mask |= 1u << index;
            }
        }

        return new AmqpProperties
        {
            MessageId = ParseIdentifier(OptionalField(fields, 0)),
            UserId = OptionalReferenceField<byte[]>(fields, 1),
            To = OptionalReferenceField<string>(fields, 2),
            Subject = OptionalReferenceField<string>(fields, 3),
            ReplyTo = OptionalReferenceField<string>(fields, 4),
            CorrelationId = ParseIdentifier(OptionalField(fields, 5)),
            ContentType = OptionalValueField<AmqpSymbol>(fields, 6),
            ContentEncoding = OptionalValueField<AmqpSymbol>(fields, 7),
            AbsoluteExpiryTime = OptionalValueField<DateTime>(fields, 8),
            CreationTime = OptionalValueField<DateTime>(fields, 9),
            GroupId = OptionalReferenceField<string>(fields, 10),
            GroupSequence = OptionalValueField<uint>(fields, 11),
            ReplyToGroupId = OptionalReferenceField<string>(fields, 12),
            FieldMask = mask,
        };
    }

    private static object? ParseIdentifier(object? value) => value switch
    {
        null or string or ulong or Guid or byte[] => value,
        _ => throw new InvalidDataException("AMQP message identifier has an invalid type."),
    };

    private static Dictionary<string, object?> ParseApplicationProperties(object? value)
    {
        if (value is null)
        {
            return [];
        }

        if (value is not AmqpMap map)
        {
            throw new InvalidDataException("AMQP application-properties section must be a map.");
        }

        var result = new Dictionary<string, object?>();
        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            if (pair.Key.Key is not string key)
            {
                throw new InvalidDataException("AMQP application-properties keys must be strings.");
            }

            result[key] = pair.Value;
        }

        return result;
    }

    private static AmqpAnnotationCollection ParseAnnotations(object? value)
    {
        if (value is null)
        {
            return AmqpAnnotationCollection.Empty;
        }

        if (value is not AmqpMap map)
        {
            throw new InvalidDataException("AMQP annotation section must be a map.");
        }

        var entries = new List<KeyValuePair<object?, object?>>(map.Count);
        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            entries.Add(new KeyValuePair<object?, object?>(pair.Key.Key, pair.Value));
        }

        return new AmqpAnnotationCollection(entries);
    }

    private static object? OptionalField(List<object?> fields, int index) =>
        index >= fields.Count ? null : fields[index];

    private static T? OptionalValueField<T>(List<object?> fields, int index)
        where T : struct
    {
        object? value = OptionalField(fields, index);
        if (value is null)
        {
            return null;
        }

        if (value is T typed)
        {
            return typed;
        }

        throw new InvalidDataException($"AMQP section field {index} has an invalid type.");
    }

    private static T? OptionalReferenceField<T>(List<object?> fields, int index)
        where T : class
    {
        object? value = OptionalField(fields, index);
        if (value is null)
        {
            return null;
        }

        if (value is T typed)
        {
            return typed;
        }

        throw new InvalidDataException($"AMQP section field {index} has an invalid type.");
    }
}
