using System.Buffers;
using System.Collections;
using System.Globalization;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;

namespace ServiceBusLite.Native.Codec;

/// <summary>
/// Owned-buffer AMQP 1.0 message codec for the native broker. Decoded values
/// retain the original canonical message bytes and never borrow a transfer
/// buffer. Encoding a modified or delivery message produces new owned bytes.
/// </summary>
public static class AmqpMessageCodec
{
    public const int MaxMessageSize = 256 * 1024;
    public const int MaxBatchMessages = 64 * 1024;
    public const uint MessageFormat = 0;
    public const uint BatchedMessageFormat = 0x80013700;
    public const string SizeExceededCondition = "amqp:link:message-size-exceeded";
    public const string DeadLetterReasonProperty = "DeadLetterReason";
    public const string DeadLetterErrorDescriptionProperty = "DeadLetterErrorDescription";
    public const string DeadLetterSourceAnnotation = "x-opt-deadletter-source";

    private const string SequenceNumberKey = "x-opt-sequence-number";
    private const string EnqueuedTimeKey = "x-opt-enqueued-time";
    private const string LockedUntilKey = "x-opt-locked-until";
    private const string MessageStateKey = "x-opt-message-state";

    /// <summary>
    /// Decodes a single message (format 0) or a Service Bus batch message
    /// (<see cref="BatchedMessageFormat"/>) into broker messages backed by
    /// owned canonical bytes. Malformed input throws <see cref="InvalidDataException"/>.
    /// </summary>
    public static IReadOnlyList<Message> Decode(ReadOnlyMemory<byte> payload, uint messageFormat) =>
        DecodeCore(payload, messageFormat, assignId: false, takeOwnership: false);

    /// <summary>
    /// Decodes an ingress message or batch and assigns a stable string message-id
    /// to every message that has none, matching the legacy host's send contract.
    /// Messages that already carry any typed message-id keep their exact canonical
    /// bytes; only messages missing an id have their properties section rewritten.
    /// </summary>
    public static IReadOnlyList<Message> DecodeSend(ReadOnlyMemory<byte> payload, uint messageFormat) =>
        DecodeCore(payload, messageFormat, assignId: true, takeOwnership: false);

    // The caller relinquishes this freshly allocated array; never pass pooled transfer storage.
    internal static IReadOnlyList<Message> DecodeOwnedSend(byte[] payload, uint messageFormat) =>
        DecodeCore(payload, messageFormat, assignId: true, takeOwnership: true);

    private static List<Message> DecodeCore(
        ReadOnlyMemory<byte> payload, uint messageFormat, bool assignId, bool takeOwnership)
    {
        if (payload.Length > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        return messageFormat switch
        {
            MessageFormat => [DecodeMessage(takeOwnership ? payload : payload.ToArray(), assignId)],
            BatchedMessageFormat => DecodeBatchPayload(payload, assignId),
            _ => throw new InvalidDataException($"Unsupported AMQP message format 0x{messageFormat:X8}."),
        };
    }

    public static Message DecodeSingle(ReadOnlyMemory<byte> payload, uint messageFormat = MessageFormat)
    {
        IReadOnlyList<Message> messages = Decode(payload, messageFormat);
        return messages.Count == 1
            ? messages[0]
            : throw new InvalidDataException("Expected exactly one AMQP message.");
    }

    public static IReadOnlyList<Message> DecodeBatch(ReadOnlyMemory<byte> payload) =>
        Decode(payload, BatchedMessageFormat);

    /// <summary>Decodes one standard message into a typed, owned envelope view.</summary>
    public static AmqpEnvelope DecodeEnvelope(ReadOnlyMemory<byte> payload)
    {
        if (payload.Length > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        byte[] owned = payload.ToArray();
        return Parse(owned);
    }

    /// <summary>Serializes an owned AMQP message from Microsoft.Azure.Amqp.</summary>
    public static byte[] Encode(AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        message.ThrowIfDisposed();
        ArraySegment<byte>[] payload = message.GetPayload(int.MaxValue, out _);
        long size = payload.Sum(segment => (long)segment.Count);
        if (size > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        var result = new byte[(int)size];
        int offset = 0;
        foreach (ArraySegment<byte> segment in payload)
        {
            segment.AsSpan().CopyTo(result.AsSpan(offset));
            offset += segment.Count;
        }

        return result;
    }

    /// <summary>Encodes a new message from typed content.</summary>
    public static byte[] Encode(AmqpMessageContent content) => AmqpEncoder.EncodeContent(content);

    /// <summary>
    /// Encodes a management or CBS reply, preserving the request's typed
    /// message-id as the reply correlation-id.
    /// </summary>
    public static byte[] EncodeManagementReply(
        ReadOnlyMemory<byte> requestPayload,
        IReadOnlyDictionary<string, object?>? applicationProperties,
        object? bodyValue,
        bool includeBody = true)
    {
        AmqpEnvelope request = DecodeEnvelope(requestPayload);
        object? correlationId = request.Properties?.MessageId;
        var content = new AmqpMessageContent
        {
            Properties = new AmqpProperties
            {
                CorrelationId = correlationId,
            },
            ApplicationProperties = applicationProperties,
            Body = includeBody ? AmqpBody.FromValue(bodyValue) : null,
        };
        return Encode(content);
    }

    /// <summary>
    /// Merges modified application properties into an encoded message. Existing
    /// keys are overwritten, new keys are added, and a <c>null</c> value removes
    /// the key from the application-properties section.
    /// </summary>
    internal static byte[] WithModifiedProperties(
        ReadOnlyMemory<byte> storedPayload,
        IReadOnlyDictionary<string, object?> propertiesToModify)
    {
        ArgumentNullException.ThrowIfNull(propertiesToModify);
        (byte[] payload, _) = ModifyApplicationProperties(storedPayload, propertiesToModify);
        return payload;
    }

    internal static Message WithModifiedProperties(
        Message message,
        IReadOnlyDictionary<string, object?> propertiesToModify)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(propertiesToModify);
        if (propertiesToModify.Count == 0)
        {
            return message;
        }

        byte[] payload = WithModifiedProperties(message.PayloadMemory, propertiesToModify);
        AmqpEnvelope rewritten = Parse(payload, materializeData: false);
        return message.WithPayload(payload, rewritten.ApplicationProperties as Dictionary<string, object?>
            ?? (rewritten.ApplicationProperties is null
                ? []
                : CloneUserProperties(rewritten.ApplicationProperties)));
    }

    private static (byte[] Payload, Dictionary<string, object?> ApplicationProperties) ModifyApplicationProperties(
        ReadOnlyMemory<byte> storedPayload,
        IReadOnlyDictionary<string, object?> propertiesToModify)
    {
        AmqpEnvelope envelope = Parse(storedPayload, materializeData: false);
        var merged = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (envelope.ApplicationProperties is { } existing)
        {
            foreach (KeyValuePair<string, object?> pair in existing)
            {
                merged[pair.Key] = pair.Value;
            }
        }

        foreach (KeyValuePair<string, object?> pair in propertiesToModify)
        {
            if (pair.Value is null)
            {
                merged.Remove(pair.Key);
            }
            else
            {
                merged[pair.Key] = pair.Value;
            }
        }

        byte[] payload = RewriteApplicationProperties(storedPayload, merged);
        return (payload, merged);
    }

    /// <summary>
    /// Returns a new canonical message with updated system properties (header TTL,
    /// message annotations for partition key and scheduled enqueue time, and AMQP
    /// properties section) and application properties. Untouched sections are copied
    /// byte-for-byte.
    /// </summary>
    public static byte[] RewriteMessage(
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, object?> applicationProperties,
        IReadOnlyDictionary<string, object?> systemProperties)
    {
        ArgumentNullException.ThrowIfNull(applicationProperties);
        ArgumentNullException.ThrowIfNull(systemProperties);
        if (payload.Length > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        AmqpEnvelope envelope = Parse(payload, materializeData: false);

        // 1. Header (rank 0) — rewrite only if TimeToLive changed.
        byte[]? encodedHeader = null;
        bool rewriteHeader = false;
        TimeSpan? newTtl = systemProperties.TryGetValue("TimeToLive", out object? ttlValue) && ttlValue is TimeSpan ts && ts > TimeSpan.Zero
            ? ts
            : null;
        if (newTtl != envelope.TimeToLive)
        {
            rewriteHeader = true;
            AmqpHeader? originalHeader = envelope.Header;
            uint? ttlMs = newTtl is { } positiveTtl
                ? (uint)Math.Clamp(positiveTtl.TotalMilliseconds, 1, uint.MaxValue - 1)
                : null;
            uint mask = (originalHeader?.FieldMask ?? 0) & ~(1u << 2);
            if (ttlMs.HasValue)
            {
                mask |= 1u << 2;
            }

            var updatedHeader = new AmqpHeader
            {
                Durable = originalHeader?.Durable,
                Priority = originalHeader?.Priority,
                Ttl = ttlMs,
                FirstAcquirer = originalHeader?.FirstAcquirer,
                DeliveryCount = originalHeader?.DeliveryCount,
                FieldMask = mask,
            };
            if (mask != 0)
            {
                encodedHeader = EncodeHeader(updatedHeader);
            }
        }

        // 2. MessageAnnotations (rank 2) — rewrite only if PartitionKey or ScheduledEnqueueTimeUtc changed.
        byte[]? encodedAnnotations = null;
        bool rewriteAnnotations = false;
        string? newPartitionKey = systemProperties.TryGetValue("PartitionKey", out object? pkValue) ? pkValue as string : null;
        DateTime? newScheduledUtc = null;
        if (systemProperties.TryGetValue("ScheduledEnqueueTimeUtc", out object? schedValue))
        {
            newScheduledUtc = schedValue switch
            {
                DateTime dt => dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime(),
                DateTimeOffset dto => dto.UtcDateTime,
                _ => null
            };
        }

        DateTime? originalScheduledUtc = null;
        if (envelope.MessageAnnotations is { } existingAnn &&
            existingAnn.TryGetValue("x-opt-scheduled-enqueue-time", out object? origSched) &&
            origSched is not null)
        {
            originalScheduledUtc = origSched switch
            {
                DateTime dt => new DateTimeOffset(dt).UtcDateTime,
                DateTimeOffset dto => dto.UtcDateTime,
                _ => null
            };
        }

        bool pkChanged = !string.Equals(newPartitionKey, envelope.PartitionKey, StringComparison.Ordinal);
        bool schedChanged = newScheduledUtc != originalScheduledUtc;
        if (pkChanged || schedChanged)
        {
            rewriteAnnotations = true;
            var entries = new List<KeyValuePair<object?, object?>>();
            if (envelope.MessageAnnotations is { } originalAnnotations)
            {
                foreach (KeyValuePair<object?, object?> entry in originalAnnotations.Entries)
                {
                    string key = AmqpAnnotationCollection.FormatKey(entry.Key);
                    if (pkChanged && key == "x-opt-partition-key")
                    {
                        continue;
                    }

                    if (schedChanged && key == "x-opt-scheduled-enqueue-time")
                    {
                        continue;
                    }

                    entries.Add(entry);
                }
            }

            if (pkChanged && newPartitionKey is not null)
            {
                entries.Add(new(new AmqpSymbol("x-opt-partition-key"), newPartitionKey));
            }

            if (schedChanged && newScheduledUtc is { } scheduled)
            {
                entries.Add(new(new AmqpSymbol("x-opt-scheduled-enqueue-time"), scheduled));
            }

            if (entries.Count > 0)
            {
                encodedAnnotations = EncodeMapSection(0x72, entries);
            }
        }

        // 3. Properties (rank 3) — rewrite only if any writable AMQP property changed.
        byte[]? encodedSystemProperties = null;
        bool rewriteProperties = false;
        AmqpProperties? originalProps = envelope.Properties;

        string? newMessageId = systemProperties.TryGetValue("MessageId", out object? midVal) ? midVal as string : null;
        string? newTo = systemProperties.TryGetValue("To", out object? toVal) ? toVal as string : null;
        string? newSubject = systemProperties.TryGetValue("Subject", out object? subjVal) && subjVal is string subjStr
            ? subjStr
            : systemProperties.TryGetValue("Label", out object? lblVal) ? lblVal as string : null;
        string? newReplyTo = systemProperties.TryGetValue("ReplyTo", out object? rtVal) ? rtVal as string : null;
        string? newCorrelationId = systemProperties.TryGetValue("CorrelationId", out object? cidVal) ? cidVal as string : null;
        string? newContentType = systemProperties.TryGetValue("ContentType", out object? ctVal) ? ctVal as string : null;
        string? newSessionId = systemProperties.TryGetValue("SessionId", out object? sidVal) ? sidVal as string : null;
        string? newReplyToSessionId = systemProperties.TryGetValue("ReplyToSessionId", out object? rtsidVal) ? rtsidVal as string : null;

        bool midChanged = !string.Equals(newMessageId, StringIdentifier(originalProps?.MessageId), StringComparison.Ordinal);
        bool toChanged = !string.Equals(newTo, originalProps?.To, StringComparison.Ordinal);
        bool subjectChanged = !string.Equals(newSubject, originalProps?.Subject, StringComparison.Ordinal);
        bool replyToChanged = !string.Equals(newReplyTo, originalProps?.ReplyTo, StringComparison.Ordinal);
        bool cidChanged = !string.Equals(newCorrelationId, StringIdentifier(originalProps?.CorrelationId), StringComparison.Ordinal);
        bool ctChanged = !string.Equals(newContentType, originalProps?.ContentType?.Value, StringComparison.Ordinal);
        bool sidChanged = !string.Equals(newSessionId, originalProps?.GroupId, StringComparison.Ordinal);
        bool rtsidChanged = !string.Equals(newReplyToSessionId, originalProps?.ReplyToGroupId, StringComparison.Ordinal);

        if (midChanged || toChanged || subjectChanged || replyToChanged || cidChanged || ctChanged || sidChanged || rtsidChanged)
        {
            rewriteProperties = true;
            uint mask = originalProps?.FieldMask ?? 0;

            object? messageId = midChanged ? newMessageId : originalProps?.MessageId;
            UpdateMask(ref mask, 0, messageId is not null);

            string? to = toChanged ? newTo : originalProps?.To;
            UpdateMask(ref mask, 2, to is not null);

            string? subject = subjectChanged ? newSubject : originalProps?.Subject;
            UpdateMask(ref mask, 3, subject is not null);

            string? replyTo = replyToChanged ? newReplyTo : originalProps?.ReplyTo;
            UpdateMask(ref mask, 4, replyTo is not null);

            object? correlationId = cidChanged ? newCorrelationId : originalProps?.CorrelationId;
            UpdateMask(ref mask, 5, correlationId is not null);

            AmqpSymbol? contentType = ctChanged
                ? (newContentType is not null ? new AmqpSymbol(newContentType) : null)
                : originalProps?.ContentType;
            UpdateMask(ref mask, 6, contentType.HasValue);

            string? groupId = sidChanged ? newSessionId : originalProps?.GroupId;
            UpdateMask(ref mask, 10, groupId is not null);

            string? replyToGroupId = rtsidChanged ? newReplyToSessionId : originalProps?.ReplyToGroupId;
            UpdateMask(ref mask, 12, replyToGroupId is not null);

            var updatedProps = new AmqpProperties
            {
                MessageId = messageId,
                UserId = originalProps?.UserId,
                To = to,
                Subject = subject,
                ReplyTo = replyTo,
                CorrelationId = correlationId,
                ContentType = contentType,
                ContentEncoding = originalProps?.ContentEncoding,
                AbsoluteExpiryTime = originalProps?.AbsoluteExpiryTime,
                CreationTime = originalProps?.CreationTime,
                GroupId = groupId,
                GroupSequence = originalProps?.GroupSequence,
                ReplyToGroupId = replyToGroupId,
                FieldMask = mask,
            };
            if (mask != 0)
            {
                encodedSystemProperties = EncodePropertiesOrNull(updatedProps);
            }
        }

        // 4. ApplicationProperties (rank 4)
        byte[]? encodedAppProperties = null;
        if (applicationProperties.Count > 0)
        {
            var buffer = new ArrayBufferWriter<byte>();
            AmqpEncoder.WriteApplicationProperties(buffer, applicationProperties);
            encodedAppProperties = buffer.WrittenSpan.ToArray();
        }

        var output = new ArrayBufferWriter<byte>(payload.Length + 64);
        bool wroteHeader = false;
        bool wroteAnnotations = false;
        bool wroteProperties = false;
        bool wroteAppProperties = false;

        foreach (AmqpSectionSpan section in envelope.Sections)
        {
            int rank = Rank(section.Kind);

            if (rewriteHeader && !wroteHeader && rank > 0)
            {
                if (encodedHeader is not null)
                {
                    WriteBytes(output, encodedHeader);
                }

                wroteHeader = true;
            }
            if (rewriteAnnotations && !wroteAnnotations && rank > 2)
            {
                if (encodedAnnotations is not null)
                {
                    WriteBytes(output, encodedAnnotations);
                }

                wroteAnnotations = true;
            }
            if (rewriteProperties && !wroteProperties && rank > 3)
            {
                if (encodedSystemProperties is not null)
                {
                    WriteBytes(output, encodedSystemProperties);
                }

                wroteProperties = true;
            }
            if (!wroteAppProperties && rank > 4)
            {
                if (encodedAppProperties is not null)
                {
                    WriteBytes(output, encodedAppProperties);
                }

                wroteAppProperties = true;
            }

            switch (section.Kind)
            {
                case AmqpSectionKind.Header when rewriteHeader:
                    if (encodedHeader is not null)
                    {
                        WriteBytes(output, encodedHeader);
                    }

                    wroteHeader = true;
                    continue;
                case AmqpSectionKind.MessageAnnotations when rewriteAnnotations:
                    if (encodedAnnotations is not null)
                    {
                        WriteBytes(output, encodedAnnotations);
                    }

                    wroteAnnotations = true;
                    continue;
                case AmqpSectionKind.Properties when rewriteProperties:
                    if (encodedSystemProperties is not null)
                    {
                        WriteBytes(output, encodedSystemProperties);
                    }

                    wroteProperties = true;
                    continue;
                case AmqpSectionKind.ApplicationProperties:
                    if (encodedAppProperties is not null)
                    {
                        WriteBytes(output, encodedAppProperties);
                    }

                    wroteAppProperties = true;
                    continue;
            }

            WriteBytes(output, payload.Span.Slice(section.Offset, section.Length));
        }

        if (rewriteHeader && !wroteHeader && encodedHeader is not null)
        {
            WriteBytes(output, encodedHeader);
        }

        if (rewriteAnnotations && !wroteAnnotations && encodedAnnotations is not null)
        {
            WriteBytes(output, encodedAnnotations);
        }

        if (rewriteProperties && !wroteProperties && encodedSystemProperties is not null)
        {
            WriteBytes(output, encodedSystemProperties);
        }

        if (!wroteAppProperties && encodedAppProperties is not null)
        {
            WriteBytes(output, encodedAppProperties);
        }

        if (output.WrittenCount > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        return output.WrittenSpan.ToArray();
    }

    private static void UpdateMask(ref uint mask, int bit, bool present)
    {
        if (present)
        {
            mask |= 1u << bit;
        }
        else
        {
            mask &= ~(1u << bit);
        }
    }

    /// <summary>
    /// Returns a new canonical message with the application-properties section
    /// replaced. All untouched sections are copied byte-for-byte.
    /// </summary>
    public static byte[] RewriteApplicationProperties(
        ReadOnlyMemory<byte> payload,
        IReadOnlyDictionary<string, object?> applicationProperties)
    {
        ArgumentNullException.ThrowIfNull(applicationProperties);
        if (payload.Length > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        AmqpEnvelope envelope = Parse(payload, materializeData: false);
        byte[]? encodedProperties = null;
        if (applicationProperties.Count > 0)
        {
            var buffer = new ArrayBufferWriter<byte>();
            AmqpEncoder.WriteApplicationProperties(buffer, applicationProperties);
            encodedProperties = buffer.WrittenSpan.ToArray();
        }

        var output = new ArrayBufferWriter<byte>(payload.Length);
        bool wroteProperties = false;
        bool hadOriginalProperties = false;
        foreach (AmqpSectionSpan section in envelope.Sections)
        {
            if (section.Kind == AmqpSectionKind.ApplicationProperties)
            {
                hadOriginalProperties = true;
                if (encodedProperties is not null)
                {
                    WriteBytes(output, encodedProperties);
                    wroteProperties = true;
                }

                continue;
            }

            if (!wroteProperties && encodedProperties is not null && Rank(section.Kind) > 4)
            {
                WriteBytes(output, encodedProperties);
                wroteProperties = true;
            }

            WriteBytes(output, payload.Span.Slice(section.Offset, section.Length));
        }

        if (!hadOriginalProperties && !wroteProperties && encodedProperties is not null)
        {
            WriteBytes(output, encodedProperties);
        }

        if (output.WrittenCount > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        return output.WrittenSpan.ToArray();
    }

    /// <summary>
    /// Returns a new canonical message with the specified message annotation set
    /// (replacing any existing entry with the same key). All untouched sections
    /// are copied byte-for-byte.
    /// </summary>
    public static byte[] SetMessageAnnotation(ReadOnlyMemory<byte> payload, string key, object? value)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        if (payload.Length > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        AmqpEnvelope envelope = Parse(payload, materializeData: false);
        var annotations = new List<KeyValuePair<object?, object?>>();
        bool replaced = false;
        if (envelope.MessageAnnotations is { } existingAnnotations)
        {
            foreach (KeyValuePair<object?, object?> entry in existingAnnotations.Entries)
            {
                if (string.Equals(AmqpAnnotationCollection.FormatKey(entry.Key), key, StringComparison.Ordinal))
                {
                    if (!replaced)
                    {
                        annotations.Add(new(new AmqpSymbol(key), value));
                        replaced = true;
                    }

                    continue;
                }

                annotations.Add(entry);
            }
        }

        if (!replaced)
        {
            annotations.Add(new(new AmqpSymbol(key), value));
        }

        byte[] encodedAnnotations = EncodeMapSection(0x72, annotations);
        var output = new ArrayBufferWriter<byte>(payload.Length + encodedAnnotations.Length);
        bool wroteAnnotations = false;
        foreach (AmqpSectionSpan section in envelope.Sections)
        {
            if (section.Kind == AmqpSectionKind.MessageAnnotations)
            {
                WriteBytes(output, encodedAnnotations);
                wroteAnnotations = true;
                continue;
            }

            if (!wroteAnnotations && Rank(section.Kind) > 2)
            {
                WriteBytes(output, encodedAnnotations);
                wroteAnnotations = true;
            }

            WriteBytes(output, payload.Span.Slice(section.Offset, section.Length));
        }

        if (!wroteAnnotations)
        {
            WriteBytes(output, encodedAnnotations);
        }

        if (output.WrittenCount > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        return output.WrittenSpan.ToArray();
    }

    private static byte[] AddMessageId(AmqpEnvelope envelope, ReadOnlyMemory<byte> payload, string messageId)
    {
        AmqpProperties? original = envelope.Properties;
        var properties = new AmqpProperties
        {
            MessageId = messageId,
            UserId = original?.UserId,
            To = original?.To,
            Subject = original?.Subject,
            ReplyTo = original?.ReplyTo,
            CorrelationId = original?.CorrelationId,
            ContentType = original?.ContentType,
            ContentEncoding = original?.ContentEncoding,
            AbsoluteExpiryTime = original?.AbsoluteExpiryTime,
            CreationTime = original?.CreationTime,
            GroupId = original?.GroupId,
            GroupSequence = original?.GroupSequence,
            ReplyToGroupId = original?.ReplyToGroupId,
            FieldMask = (original?.FieldMask ?? 0) | 1u,
        };
        byte[] encodedProperties = EncodePropertiesOrNull(properties)!;

        int offset = payload.Length;
        int replaced = 0;
        foreach (AmqpSectionSpan section in envelope.Sections)
        {
            if (Rank(section.Kind) >= 3)
            {
                offset = section.Offset;
                replaced = section.Kind == AmqpSectionKind.Properties ? section.Length : 0;
                break;
            }
        }

        if (payload.Length - replaced + encodedProperties.Length > MaxMessageSize)
        {
            throw new InvalidDataException("Encoded AMQP message exceeds 256 KiB.");
        }

        return [.. payload.Span[..offset], .. encodedProperties, .. payload.Span[(offset + replaced)..]];
    }

    /// <summary>
    /// Returns a broker message copy with rewritten application properties.
    /// The source message and its stored bytes are not mutated.
    /// </summary>
    public static Message Rewrite(Message message, IReadOnlyDictionary<string, object?> applicationProperties)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(applicationProperties);
        byte[] rewritten = RewriteApplicationProperties(message.PayloadMemory, applicationProperties);
        return new Message
        {
            PayloadMemory = rewritten,
            MessageId = message.MessageId,
            ContentType = message.ContentType,
            CorrelationId = message.CorrelationId,
            Subject = message.Subject,
            PartitionKey = message.PartitionKey,
            SessionId = message.SessionId,
            TimeToLive = message.TimeToLive,
            UserProperties = CloneUserProperties(applicationProperties),
            DeadLetterReason = message.DeadLetterReason,
            DeadLetterDescription = message.DeadLetterDescription,
            FlowId = message.FlowId,
            FlowStarted = message.FlowStarted,
            BranchId = message.BranchId
        };
    }

    /// <summary>
    /// Creates an owned AMQP delivery message from a broker delivery, adding
    /// broker header/annotations/expiry and DLQ properties without mutating the
    /// stored canonical payload.
    /// </summary>
    public static AmqpMessage CreateDelivery(ReceivedMessage received, bool peek = false)
    {
        ArgumentNullException.ThrowIfNull(received);
        return CreateDelivery(received, peek, received.State);
    }

    /// <summary>
    /// Creates an owned AMQP delivery message from a broker delivery using an
    /// explicit <see cref="MessageState"/> for <c>x-opt-message-state</c>.
    /// </summary>
    public static AmqpMessage CreateDelivery(
        ReceivedMessage received,
        bool peek,
        MessageState state,
        bool includeLockTokenAnnotation = false)
    {
        ArgumentNullException.ThrowIfNull(received);
        int wireState = WireMessageState(state);
        ReadOnlyMemory<byte> stored = received.PayloadMemory;
        ReadOnlySpan<byte> storedSpan = stored.Span;

        Guid? lockTokenGuid = null;
        if (includeLockTokenAnnotation && received.LockToken is { Length: 32 } lockTokenHex)
        {
            Span<byte> lockTokenBytes = stackalloc byte[16];
            if (Convert.FromHexString(lockTokenHex, lockTokenBytes, out _, out int written) == OperationStatus.Done &&
                written == 16)
            {
                lockTokenGuid = new Guid(lockTokenBytes);
            }
        }

        AmqpMessageParser.DeliveryScan scan = ScanForDelivery(
            storedSpan,
            needDeliveryAnnotations: lockTokenGuid.HasValue,
            hasExpiresAt: received.ExpiresAt.HasValue,
            peek: peek,
            needApplicationProperties: received.DeadLetterReason is not null);

        Span<byte> headerBuffer = stackalloc byte[32];
        int headerLength = AmqpEncoder.WriteDeliveryHeader(
            headerBuffer,
            scan.Header.Durable,
            scan.Header.Priority,
            scan.Header.Ttl,
            scan.Header.FirstAcquirer,
            (uint)Math.Max(0, received.DeliveryCount - 1));
        ReadOnlySpan<byte> headerSection = headerBuffer[..headerLength];

        Span<byte> annotationBuffer = stackalloc byte[160];
        ReadOnlySpan<byte> annotationSection = annotationBuffer;
        if (scan.MessageAnnotations is { } existingAnnotations)
        {
            var annotations = new List<KeyValuePair<object?, object?>>(existingAnnotations.Entries.Count + 4);
            foreach (KeyValuePair<object?, object?> entry in existingAnnotations.Entries)
            {
                string key = AmqpAnnotationCollection.FormatKey(entry.Key);
                if (key is SequenceNumberKey or EnqueuedTimeKey or LockedUntilKey or MessageStateKey)
                {
                    continue;
                }

                annotations.Add(entry);
            }

            annotations.Add(new(new AmqpSymbol(SequenceNumberKey), received.SequenceNumber));
            annotations.Add(new(new AmqpSymbol(EnqueuedTimeKey), received.EnqueuedTime.UtcDateTime));
            if (received.LockedUntil is { } lockedUntil)
            {
                annotations.Add(new(new AmqpSymbol(LockedUntilKey), lockedUntil.UtcDateTime));
            }

            annotations.Add(new(new AmqpSymbol(MessageStateKey), wireState));
            annotationSection = EncodeMapSection(0x72, annotations);
        }
        else
        {
            int annotationLength = AmqpEncoder.WriteDeliveryMessageAnnotations(
                annotationBuffer,
                received.SequenceNumber,
                received.EnqueuedTime.UtcDateTime,
                received.LockedUntil?.UtcDateTime,
                wireState);
            annotationSection = annotationBuffer[..annotationLength];
        }

        byte[]? propertiesBytes = null;
        if (scan.SetExpiry)
        {
            AmqpProperties properties = new()
            {
                MessageId = scan.Properties?.MessageId,
                UserId = scan.Properties?.UserId,
                To = scan.Properties?.To,
                Subject = scan.Properties?.Subject,
                ReplyTo = scan.Properties?.ReplyTo,
                CorrelationId = scan.Properties?.CorrelationId,
                ContentType = scan.Properties?.ContentType,
                ContentEncoding = scan.Properties?.ContentEncoding,
                AbsoluteExpiryTime = received.ExpiresAt!.Value.UtcDateTime,
                // Azure.Core reconstructs TimeToLive as AbsoluteExpiryTime - CreationTime
                // when both are present. Pin CreationTime to the broker enqueue instant
                // so the sender's original timestamp cannot add queue latency to TTL.
                CreationTime = received.EnqueuedTime.UtcDateTime,
                GroupId = scan.Properties?.GroupId,
                GroupSequence = scan.Properties?.GroupSequence,
                ReplyToGroupId = scan.Properties?.ReplyToGroupId,
                FieldMask = scan.Properties?.FieldMask ?? 0,
            };
            propertiesBytes = EncodePropertiesOrNull(properties);
        }

        byte[]? applicationPropertyBytes = null;
        if (received.DeadLetterReason is { } reason)
        {
            Dictionary<string, object?> applicationProperties =
                scan.ApplicationProperties ?? [with(StringComparer.Ordinal)];
            applicationProperties[DeadLetterReasonProperty] = reason;
            if (received.DeadLetterDescription is { } description)
            {
                applicationProperties[DeadLetterErrorDescriptionProperty] = description;
            }

            var buffer = new ArrayBufferWriter<byte>();
            AmqpEncoder.WriteApplicationProperties(buffer, applicationProperties);
            applicationPropertyBytes = buffer.WrittenSpan.ToArray();
        }

        byte[]? deliveryAnnotationBytes = null;
        if (lockTokenGuid is { } lockGuid)
        {
            var deliveryAnnotations = new List<KeyValuePair<object?, object?>>();
            if (scan.DeliveryAnnotations is { } existingDeliveryAnnotations)
            {
                foreach (KeyValuePair<object?, object?> entry in existingDeliveryAnnotations.Entries)
                {
                    if (AmqpAnnotationCollection.FormatKey(entry.Key) is not "x-opt-lock-token")
                    {
                        deliveryAnnotations.Add(entry);
                    }
                }
            }

            deliveryAnnotations.Add(new(
                new AmqpSymbol("x-opt-lock-token"),
                lockGuid));
            deliveryAnnotationBytes = EncodeMapSection(0x71, deliveryAnnotations);
        }

        ReadOnlySpan<byte> deliveryAnnotationsSection = deliveryAnnotationBytes is not null
            ? deliveryAnnotationBytes
            : scan.DeliveryAnnotationsSpan.Length > 0
                ? storedSpan.Slice(scan.DeliveryAnnotationsSpan.Offset, scan.DeliveryAnnotationsSpan.Length)
                : default;
        ReadOnlySpan<byte> propertiesSection = propertiesBytes is not null
            ? propertiesBytes
            : scan.PropertiesSpan.Length > 0
                ? storedSpan.Slice(scan.PropertiesSpan.Offset, scan.PropertiesSpan.Length)
                : default;
        ReadOnlySpan<byte> applicationSection = applicationPropertyBytes is not null
            ? applicationPropertyBytes
            : scan.ApplicationPropertiesSpan.Length > 0
                ? storedSpan.Slice(scan.ApplicationPropertiesSpan.Offset, scan.ApplicationPropertiesSpan.Length)
                : default;
        ReadOnlySpan<byte> tail = storedSpan[scan.SuffixOffset..];

        int totalLength =
            headerSection.Length +
            deliveryAnnotationsSection.Length +
            annotationSection.Length +
            propertiesSection.Length +
            applicationSection.Length +
            tail.Length;
        byte[] deliveryBytes = GC.AllocateUninitializedArray<byte>(totalLength);
        int offset = 0;
        headerSection.CopyTo(deliveryBytes.AsSpan(offset));
        offset += headerSection.Length;
        if (!deliveryAnnotationsSection.IsEmpty)
        {
            deliveryAnnotationsSection.CopyTo(deliveryBytes.AsSpan(offset));
            offset += deliveryAnnotationsSection.Length;
        }
        annotationSection.CopyTo(deliveryBytes.AsSpan(offset));
        offset += annotationSection.Length;
        if (!propertiesSection.IsEmpty)
        {
            propertiesSection.CopyTo(deliveryBytes.AsSpan(offset));
            offset += propertiesSection.Length;
        }
        if (!applicationSection.IsEmpty)
        {
            applicationSection.CopyTo(deliveryBytes.AsSpan(offset));
            offset += applicationSection.Length;
        }
        if (!tail.IsEmpty)
        {
            tail.CopyTo(deliveryBytes.AsSpan(offset));
        }

        var stream = new BufferListStream([new ArraySegment<byte>(deliveryBytes)]);
        var deliveryMessage = AmqpMessage.CreateAmqpStreamMessage(stream, payloadInitialized: true);
        deliveryMessage.DeliveryTag = DeliveryTag(received.LockToken);
        return deliveryMessage;
    }

    /// <summary>Old-host compatible string form of a typed AMQP message identifier.</summary>
    public static string? StringIdentifier(object? value) => value switch
    {
        null => null,
        string text => text,
        byte[] bytes => Convert.ToBase64String(bytes),
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString(),
    };

    private static List<Message> DecodeBatchPayload(ReadOnlyMemory<byte> payload, bool assignId)
    {
        // The wrapper never escapes. Its binary values are newly allocated arrays,
        // each of which becomes the owned canonical buffer for one inner message.
        AmqpEnvelope batch = Parse(payload);
        if (batch.Body.Kind != AmqpBodyKind.Data)
        {
            throw new InvalidDataException("The AMQP batch body must contain data sections.");
        }

        if (batch.Body.DataSections.Count == 0)
        {
            throw new InvalidDataException("The AMQP batch must contain at least one message.");
        }

        if (batch.Body.DataSections.Count > MaxBatchMessages)
        {
            throw new InvalidDataException("The AMQP batch contains too many messages.");
        }

        var messages = new List<Message>(batch.Body.DataSections.Count);
        foreach (byte[] section in batch.Body.DataSections)
        {
            if (section.Length == 0)
            {
                throw new InvalidDataException("The AMQP batch contains an empty message.");
            }

            if (section.Length > MaxMessageSize)
            {
                throw new InvalidDataException("The AMQP batch contains a message larger than 256 KiB.");
            }

            try
            {
                messages.Add(DecodeMessage(section, assignId));
            }
            catch (Exception exception) when (exception is not (OutOfMemoryException or OperationCanceledException))
            {
                throw new InvalidDataException("The AMQP batch contains a malformed message.", exception);
            }
        }

        return messages;
    }

    private static AmqpMessageParser.DeliveryScan ScanForDelivery(
        ReadOnlySpan<byte> payload,
        bool needDeliveryAnnotations,
        bool hasExpiresAt,
        bool peek,
        bool needApplicationProperties)
    {
        try
        {
            return AmqpMessageParser.ScanForDelivery(
                payload, needDeliveryAnnotations, hasExpiresAt, peek, needApplicationProperties);
        }
        catch (InvalidDataException)
        {
            throw;
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or OperationCanceledException))
        {
            throw new InvalidDataException("Malformed AMQP message.", exception);
        }
    }

    private static AmqpEnvelope Parse(ReadOnlyMemory<byte> owned, bool materializeData = true)
    {
        try
        {
            return AmqpMessageParser.Parse(owned, materializeData);
        }
        catch (InvalidDataException)
        {
            throw;
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or OperationCanceledException))
        {
            throw new InvalidDataException("Malformed AMQP message.", exception);
        }
    }

    private static readonly Message.SendSchedule NoSchedule = new(Time: null);

    private static Message.SendSchedule? ParseSchedule(AmqpAnnotationCollection? annotations)
    {
        if (annotations is null || !annotations.TryGetValue("x-opt-scheduled-enqueue-time", out object? value))
        {
            return NoSchedule;
        }

        // Leave unsupported values uncached. Queue validation must reject them at
        // the usual point; management also accepts a described DateTimeOffset.
        return value switch
        {
            null => NoSchedule,
            DateTime dateTime => new(new DateTimeOffset(dateTime)),
            DateTimeOffset dateTimeOffset => new(dateTimeOffset),
            _ => null,
        };
    }

    internal static DateTimeOffset? ScheduledEnqueueTime(Message message) =>
        (message.ParsedSchedule ?? ParseSchedule(Parse(message.PayloadMemory, materializeData: false).MessageAnnotations)
            ?? throw new InvalidDataException("Invalid scheduled enqueue time.")).Time;

    private static Message DecodeMessage(ReadOnlyMemory<byte> payload, bool assignId) =>
        DecodeMessage(payload, assignId, out _);

    internal static Message DecodeOwnedScheduledSend(byte[] payload, out AmqpAnnotationCollection? annotations) =>
        DecodeMessage(payload, assignId: true, out annotations);

    private static Message DecodeMessage(ReadOnlyMemory<byte> payload, bool assignId, out AmqpAnnotationCollection? annotations)
    {
        AmqpEnvelope envelope = Parse(payload, materializeData: false);
        annotations = envelope.MessageAnnotations;
        string? messageId = StringIdentifier(envelope.MessageId);
        AmqpEnvelope? cachedEnvelope = envelope;
        if (assignId && envelope.MessageId is null)
        {
            messageId = Guid.NewGuid().ToString("N");
            payload = AddMessageId(envelope, payload, messageId);
            // Only these properties can gain a zero-width constructor (ulong0 or
            // uint0) during re-encoding. Recheck the message-wide budget in that
            // case without materializing data sections.
            if (envelope.Properties is { CorrelationId: 0UL } or { GroupSequence: 0 })
            {
                envelope = Parse(payload, materializeData: false);
                cachedEnvelope = envelope;
            }
            else
            {
                AmqpProperties? original = envelope.Properties;
                cachedEnvelope = new AmqpEnvelope
                {
                    RawBytes = payload,
                    Sections = envelope.Sections,
                    Header = envelope.Header,
                    DeliveryAnnotations = envelope.DeliveryAnnotations,
                    MessageAnnotations = envelope.MessageAnnotations,
                    Properties = new AmqpProperties
                    {
                        MessageId = messageId,
                        UserId = original?.UserId,
                        To = original?.To,
                        Subject = original?.Subject,
                        ReplyTo = original?.ReplyTo,
                        CorrelationId = original?.CorrelationId,
                        ContentType = original?.ContentType,
                        ContentEncoding = original?.ContentEncoding,
                        AbsoluteExpiryTime = original?.AbsoluteExpiryTime,
                        CreationTime = original?.CreationTime,
                        GroupId = original?.GroupId,
                        GroupSequence = original?.GroupSequence,
                        ReplyToGroupId = original?.ReplyToGroupId,
                        FieldMask = (original?.FieldMask ?? 0) | 1u,
                    },
                    ApplicationProperties = envelope.ApplicationProperties,
                    Body = envelope.Body,
                    Footer = envelope.Footer,
                };
            }
        }

        IReadOnlyDictionary<string, object?>? applicationProperties = envelope.ApplicationProperties;
        return new Message
        {
            PayloadMemory = payload,
            ParsedSchedule = ParseSchedule(annotations),
            ParsedEnvelope = cachedEnvelope,
            MessageId = messageId,
            ContentType = envelope.Properties?.ContentType?.Value,
            CorrelationId = StringIdentifier(envelope.Properties?.CorrelationId),
            Subject = envelope.Properties?.Subject,
            PartitionKey = envelope.PartitionKey,
            SessionId = envelope.Properties?.GroupId,
            TimeToLive = envelope.TimeToLive,
            UserProperties = applicationProperties as Dictionary<string, object?>
                ?? (applicationProperties is null
                    ? []
                    : CloneUserProperties(applicationProperties)),
        };
    }

    private static Dictionary<string, object?> CloneUserProperties(IReadOnlyDictionary<string, object?> properties)
    {
        var result = new Dictionary<string, object?>(properties.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> property in properties)
        {
            result[property.Key] = CloneValue(property.Value);
        }

        return result;
    }

    private static object? CloneValue(object? value) => value switch
    {
        null or bool or byte or ushort or uint or ulong or sbyte or short or int or long or float or double
            or char or DateTime or Guid or string or AmqpSymbol => value,
        byte[] bytes => (byte[])bytes.Clone(),
        AmqpDecimal amqpDecimal => new AmqpDecimal(amqpDecimal.Bytes.Span),
        DescribedType described => new DescribedType(CloneValue(described.Descriptor), CloneValue(described.Value)),
        AmqpArray array => new AmqpArray(
            array.ElementFormatCode,
            CloneValue(array.ElementDescriptor),
            [.. array.Items.Select(CloneValue)]),
        AmqpMap map => CloneMap(map),
        IList list => CloneList(list),
        _ => value,
    };

    private static AmqpMap CloneMap(AmqpMap map)
    {
        var result = new AmqpMap();
        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            object? key = CloneValue(pair.Key.Key);
            result[new MapKey(key!)] = CloneValue(pair.Value)!;
        }

        return result;
    }

    private static List<object?> CloneList(IList list)
    {
        var result = new List<object?>(list.Count);
        foreach (object? item in list)
        {
            result.Add(CloneValue(item));
        }

        return result;
    }

    private static byte[] EncodeHeader(AmqpHeader header)
    {
        var buffer = new ArrayBufferWriter<byte>();
        AmqpEncoder.WriteHeader(buffer, header);
        return buffer.WrittenSpan.ToArray();
    }

    private static byte[] EncodeMapSection(ulong code, IReadOnlyList<KeyValuePair<object?, object?>> entries)
    {
        var buffer = new ArrayBufferWriter<byte>();
        AmqpEncoder.WriteMapSection(buffer, code, entries);
        return buffer.WrittenSpan.ToArray();
    }

    private static byte[]? EncodePropertiesOrNull(AmqpProperties properties)
    {
        var buffer = new ArrayBufferWriter<byte>();
        AmqpEncoder.WriteProperties(buffer, properties);
        return buffer.WrittenSpan.ToArray();
    }

    private static int WireMessageState(MessageState state) => state switch
    {
        MessageState.Active or MessageState.Locked => 0,
        MessageState.Deferred => 1,
        MessageState.Scheduled => 2,
        _ => throw new ArgumentOutOfRangeException(nameof(state), state, "Unknown message state."),
    };

    private static int Rank(AmqpSectionKind kind) => kind switch
    {
        AmqpSectionKind.Header => 0,
        AmqpSectionKind.DeliveryAnnotations => 1,
        AmqpSectionKind.MessageAnnotations => 2,
        AmqpSectionKind.Properties => 3,
        AmqpSectionKind.ApplicationProperties => 4,
        AmqpSectionKind.Data or AmqpSectionKind.AmqpSequence or AmqpSectionKind.AmqpValue => 5,
        AmqpSectionKind.Footer => 6,
        _ => throw new InvalidDataException("Unknown AMQP section kind."),
    };

    private static ArraySegment<byte> DeliveryTag(string? lockToken)
    {
        if (lockToken is not null)
        {
            byte[]? decoded = null;
            if (lockToken.Length % 2 == 0)
            {
                try
                {
                    decoded = Convert.FromHexString(lockToken);
                }
                catch (FormatException)
                {
                }
            }

            if (decoded is { Length: > 0 })
            {
                return new ArraySegment<byte>(decoded);
            }
        }

        return new ArraySegment<byte>(Guid.NewGuid().ToByteArray());
    }

    private static void WriteBytes(ArrayBufferWriter<byte> writer, ReadOnlySpan<byte> bytes)
    {
        if (bytes.IsEmpty)
        {
            return;
        }

        Span<byte> destination = writer.GetSpan(bytes.Length);
        bytes.CopyTo(destination);
        writer.Advance(bytes.Length);
    }
}
