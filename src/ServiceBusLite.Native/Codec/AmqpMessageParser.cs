using System.Buffers;
using System.Text.Unicode;
using Microsoft.Azure.Amqp.Encoding;

namespace ServiceBusLite.Native.Codec;

internal enum AmqpSearchBodyResult
{
    Match,
    NoMatch,
    NonText,
    Oversized,
}

/// <summary>Parses and strictly validates one AMQP 1.0 message.</summary>
internal static class AmqpMessageParser
{
    private const byte Described = 0x00;

    private static readonly SearchValues<byte> NonAsciiOrInvalidControlBytes = CreateNonAsciiOrInvalidControlBytes();
    private static readonly SearchValues<byte> InvalidAsciiControlBytes = CreateInvalidAsciiControlBytes();

    internal readonly record struct HeaderFields(
        bool? Durable,
        byte? Priority,
        uint? Ttl,
        bool? FirstAcquirer,
        uint? DeliveryCount,
        uint FieldMask)
    {
        public bool HasExplicitTtl => Ttl is > 0 and < uint.MaxValue;
    }

    internal struct DeliveryScan
    {
        public HeaderFields Header;
        public AmqpSectionSpan DeliveryAnnotationsSpan;
        public AmqpAnnotationCollection? DeliveryAnnotations;
        public AmqpAnnotationCollection? MessageAnnotations;
        public AmqpSectionSpan PropertiesSpan;
        public AmqpProperties? Properties;
        public AmqpSectionSpan ApplicationPropertiesSpan;
        public Dictionary<string, object?>? ApplicationProperties;
        public int SuffixOffset;
        public bool SetExpiry;
    }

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

            if (kind == AmqpSectionKind.ApplicationProperties)
            {
                applicationProperties = decoder.ReadApplicationPropertiesMap(1);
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
            ApplicationProperties = applicationProperties,
            Body = body,
            Footer = footer,
        };
    }

    // Stored envelopes have already passed full validation on ingress. Scan only
    // the prefix sections needed for delivery assembly, skipping unchanged
    // DeliveryAnnotations, Properties, ApplicationProperties, and body/footer in O(1).
    internal static DeliveryScan ScanForDelivery(
        ReadOnlySpan<byte> payload,
        bool needDeliveryAnnotations,
        bool hasExpiresAt,
        bool peek,
        bool needApplicationProperties)
    {
        if (payload.Length > AmqpMessageCodec.MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        var decoder = new AmqpDecoder(payload);
        var scan = new DeliveryScan
        {
            SuffixOffset = payload.Length,
            SetExpiry = hasExpiresAt && !peek,
        };

        int rank = -1;
        AmqpBodyKind bodyKind = AmqpBodyKind.None;
        while (decoder.Remaining > 0)
        {
            int start = decoder.Position;
            AmqpSectionKind kind = ReadSectionKind(ref decoder);
            ValidateSectionOrder(kind, ref rank, ref bodyKind);
            switch (kind)
            {
                case AmqpSectionKind.Header:
                    scan.Header = decoder.ReadHeaderFields(1);
                    scan.SetExpiry = hasExpiresAt && (!peek || scan.Header.HasExplicitTtl);
                    break;
                case AmqpSectionKind.DeliveryAnnotations:
                    if (needDeliveryAnnotations)
                    {
                        scan.DeliveryAnnotations = ParseAnnotations(decoder.ReadValue(1));
                    }
                    else
                    {
                        decoder.SkipMap();
                        scan.DeliveryAnnotationsSpan = new AmqpSectionSpan(kind, start, decoder.Position - start);
                    }

                    break;
                case AmqpSectionKind.MessageAnnotations:
                    scan.MessageAnnotations = ParseAnnotations(decoder.ReadValue(1));
                    break;
                case AmqpSectionKind.Properties:
                    if (scan.SetExpiry)
                    {
                        scan.Properties = ParseProperties(decoder.ReadValue(1));
                    }
                    else
                    {
                        decoder.SkipList();
                        scan.PropertiesSpan = new AmqpSectionSpan(kind, start, decoder.Position - start);
                    }

                    break;
                case AmqpSectionKind.ApplicationProperties:
                    if (needApplicationProperties)
                    {
                        scan.ApplicationProperties = decoder.ReadApplicationPropertiesMap(1);
                    }
                    else
                    {
                        decoder.SkipMap();
                        scan.ApplicationPropertiesSpan = new AmqpSectionSpan(kind, start, decoder.Position - start);
                    }

                    break;
                default:
                    scan.SuffixOffset = start;
                    return scan;
            }
        }

        return scan;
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
                case AmqpSectionKind.Properties:
                    decoder.SkipList();
                    break;
                case AmqpSectionKind.DeliveryAnnotations:
                case AmqpSectionKind.MessageAnnotations:
                    decoder.SkipMap();
                    break;
                case AmqpSectionKind.ApplicationProperties:
                    return decoder.ReadApplicationPropertiesMap(1);
                default:
                    return null;
            }
        }
        return null;
    }

    internal static AmqpSearchBodyResult InspectForSearch(
        ReadOnlySpan<byte> payload,
        bool checkProperty,
        ReadOnlySpan<byte> utf8PropertyName,
        Func<object?, bool>? propertyMatches,
        bool checkBody,
        bool hasValidTerm,
        ReadOnlySpan<byte> utf8Term,
        int maxBodyBytes)
    {
        if (payload.Length is 0 or > AmqpMessageCodec.MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message size is invalid.");
        }

        var decoder = new AmqpDecoder(payload);
        bool propertyChecked = !checkProperty;
        bool propertyMatched = !checkProperty;

        while (decoder.Remaining > 0)
        {
            AmqpSectionKind kind = ReadSectionKind(ref decoder);
            switch (kind)
            {
                case AmqpSectionKind.Header:
                case AmqpSectionKind.DeliveryAnnotations:
                case AmqpSectionKind.MessageAnnotations:
                case AmqpSectionKind.Properties:
                    decoder.SkipValue(1);
                    break;

                case AmqpSectionKind.ApplicationProperties:
                    if (!checkProperty)
                    {
                        decoder.SkipValue(1);
                    }
                    else
                    {
                        propertyChecked = true;
                        propertyMatched = MatchApplicationProperty(ref decoder, utf8PropertyName, propertyMatches!);
                        if (!propertyMatched)
                        {
                            return AmqpSearchBodyResult.NoMatch;
                        }

                        if (!checkBody)
                        {
                            return AmqpSearchBodyResult.Match;
                        }
                    }
                    break;

                case AmqpSectionKind.Data:
                    if (!propertyChecked)
                    {
                        return AmqpSearchBodyResult.NoMatch;
                    }

                    if (!checkBody)
                    {
                        return AmqpSearchBodyResult.Match;
                    }

                    return MatchDataBody(payload, ref decoder, hasValidTerm, utf8Term, maxBodyBytes);

                case AmqpSectionKind.AmqpValue:
                    if (!propertyChecked)
                    {
                        return AmqpSearchBodyResult.NoMatch;
                    }

                    if (!checkBody)
                    {
                        return AmqpSearchBodyResult.Match;
                    }

                    if (!decoder.TryReadStringSpan(out ReadOnlySpan<byte> stringUtf8))
                    {
                        return AmqpSearchBodyResult.NonText;
                    }

                    if (stringUtf8.Length > maxBodyBytes)
                    {
                        return AmqpSearchBodyResult.Oversized;
                    }

                    return ScanUtf8Body(stringUtf8, hasValidTerm, utf8Term);

                case AmqpSectionKind.AmqpSequence:
                    if (!propertyChecked)
                    {
                        return AmqpSearchBodyResult.NoMatch;
                    }

                    return checkBody ? AmqpSearchBodyResult.NonText : AmqpSearchBodyResult.Match;

                case AmqpSectionKind.Footer:
                    if (!propertyChecked)
                    {
                        return AmqpSearchBodyResult.NoMatch;
                    }

                    return checkBody ? AmqpSearchBodyResult.NonText : AmqpSearchBodyResult.Match;

                default:
                    throw new InvalidDataException("Unknown AMQP message section.");
            }
        }

        if (!propertyMatched)
        {
            return AmqpSearchBodyResult.NoMatch;
        }

        return checkBody ? AmqpSearchBodyResult.NonText : AmqpSearchBodyResult.Match;
    }

    private static bool MatchApplicationProperty(
        ref AmqpDecoder decoder,
        ReadOnlySpan<byte> utf8PropertyName,
        Func<object?, bool> propertyMatches)
    {
        if (!decoder.TryReadMapHeader(out int pairCount, out int endPosition))
        {
            return false;
        }

        bool found = false;
        object? matchedValue = null;
        for (int i = 0; i < pairCount; i++)
        {
            if (!decoder.TryReadStringSpan(out ReadOnlySpan<byte> keySpan))
            {
                throw new InvalidDataException("AMQP application-properties keys must be strings.");
            }

            if (keySpan.SequenceEqual(utf8PropertyName))
            {
                matchedValue = decoder.ReadValue(1);
                found = true;
            }
            else
            {
                decoder.SkipValue(1);
            }
        }

        decoder.VerifyContainerEnd(endPosition);
        return found && propertyMatches(matchedValue);
    }

    private static AmqpSearchBodyResult MatchDataBody(
        ReadOnlySpan<byte> payload,
        ref AmqpDecoder decoder,
        bool hasValidTerm,
        ReadOnlySpan<byte> utf8Term,
        int maxBodyBytes)
    {
        ReadOnlySpan<byte> first = decoder.ReadDataSpan();
        int totalLength = first.Length;
        if (totalLength > maxBodyBytes)
        {
            return AmqpSearchBodyResult.Oversized;
        }

        // Fast path: single Data section (99.9%+ of messages) — scan zero-copy in place.
        if (decoder.Remaining == 0)
        {
            return ScanUtf8Body(first, hasValidTerm, utf8Term);
        }

        AmqpSectionKind nextKind = ReadSectionKind(ref decoder);
        if (nextKind != AmqpSectionKind.Data)
        {
            return ScanUtf8Body(first, hasValidTerm, utf8Term);
        }

        // Rare multi-Data section path: collect slice ranges up to maxBodyBytes, then combine via ArrayPool.
        ReadOnlySpan<byte> second = decoder.ReadDataSpan();
        totalLength += second.Length;
        if (totalLength > maxBodyBytes)
        {
            return AmqpSearchBodyResult.Oversized;
        }

        var extraRanges = new List<(int Start, int Length)>
        {
            (decoder.Position - second.Length, second.Length),
        };

        while (decoder.Remaining > 0)
        {
            AmqpSectionKind kind = ReadSectionKind(ref decoder);
            if (kind != AmqpSectionKind.Data)
            {
                break;
            }

            ReadOnlySpan<byte> chunk = decoder.ReadDataSpan();
            totalLength += chunk.Length;
            if (totalLength > maxBodyBytes)
            {
                return AmqpSearchBodyResult.Oversized;
            }

            extraRanges.Add((decoder.Position - chunk.Length, chunk.Length));
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(totalLength);
        try
        {
            first.CopyTo(rented);
            int offset = first.Length;
            foreach ((int start, int length) in extraRanges)
            {
                payload.Slice(start, length).CopyTo(rented.AsSpan(offset, length));
                offset += length;
            }

            return ScanUtf8Body(rented.AsSpan(0, totalLength), hasValidTerm, utf8Term);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private static AmqpSearchBodyResult ScanUtf8Body(
        ReadOnlySpan<byte> bodySpan,
        bool hasValidTerm,
        ReadOnlySpan<byte> utf8Term)
    {
        if (!bodySpan.ContainsAny(NonAsciiOrInvalidControlBytes))
        {
            return hasValidTerm && bodySpan.IndexOf(utf8Term) >= 0
                ? AmqpSearchBodyResult.Match
                : AmqpSearchBodyResult.NoMatch;
        }

        if (bodySpan.ContainsAny(InvalidAsciiControlBytes))
        {
            return AmqpSearchBodyResult.NonText;
        }

        if (!Utf8.IsValid(bodySpan))
        {
            return AmqpSearchBodyResult.NonText;
        }

        ReadOnlySpan<byte> scan = bodySpan;
        while (true)
        {
            int pos = scan.IndexOf((byte)0xC2);
            if (pos < 0)
            {
                break;
            }

            if (scan[pos + 1] <= 0x9F)
            {
                return AmqpSearchBodyResult.NonText;
            }

            scan = scan[(pos + 2)..];
        }

        return hasValidTerm && bodySpan.IndexOf(utf8Term) >= 0
            ? AmqpSearchBodyResult.Match
            : AmqpSearchBodyResult.NoMatch;
    }

    private static SearchValues<byte> CreateNonAsciiOrInvalidControlBytes()
    {
        var bytes = new List<byte>();
        for (int b = 0; b <= 0xFF; b++)
        {
            if (b is >= 0x7F or (< 0x20 and not (0x09 or 0x0A or 0x0D)))
            {
                bytes.Add((byte)b);
            }
        }

        return SearchValues.Create(bytes.ToArray());
    }

    private static SearchValues<byte> CreateInvalidAsciiControlBytes()
    {
        var bytes = new List<byte>();
        for (int b = 0; b <= 0x7F; b++)
        {
            if (b is 0x7F or (< 0x20 and not (0x09 or 0x0A or 0x0D)))
            {
                bytes.Add((byte)b);
            }
        }

        return SearchValues.Create(bytes.ToArray());
    }

    private static AmqpSectionKind ReadSectionKind(ref AmqpDecoder decoder)
    {
        byte marker = decoder.ReadFormatCode();
        if (marker != Described)
        {
            throw new InvalidDataException("AMQP message section does not start with a described type.");
        }

        return decoder.ReadSectionDescriptor();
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
