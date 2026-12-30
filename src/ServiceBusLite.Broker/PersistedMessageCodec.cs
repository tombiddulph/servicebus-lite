using System.Buffers;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Entry = ServiceBusLite.Broker.MessageQueue.Entry;

namespace ServiceBusLite.Broker;

internal static class PersistedMessageCodec
{
    internal static PersistedMessage ToPersisted(Entry entry) =>
        ToPersisted(entry, entry.State, entry.DeliveryCount, entry.LockToken, entry.LockedUntil);

    internal static PersistedMessage ToPersisted(Entry entry, MessageState state, int deliveryCount, string? lockToken,
        DateTimeOffset? lockedUntil) =>
        ToPersisted(entry, entry.Message, state, deliveryCount, lockToken, lockedUntil);

    internal static PersistedMessage ToPersisted(Entry entry, Message message, MessageState state, int deliveryCount,
        string? lockToken, DateTimeOffset? lockedUntil) =>
        new(
            ToPayloadArray(message.PayloadMemory),
            message.MessageId,
            message.ContentType,
            message.CorrelationId,
            message.Subject,
            message.PartitionKey,
            message.SessionId,
            message.TimeToLive?.Ticks,
            SerializeUserProperties(message.UserProperties),
            entry.EnqueuedTime,
            entry.ExpiresAt,
            entry.ScheduledFor,
            state,
            deliveryCount,
            lockToken,
            lockedUntil,
            message.DeadLetterReason,
            message.DeadLetterDescription);

    internal static PersistedMessage ToDeadLetterPersisted(Entry entry, Message message, string reason,
        string? description) =>
        new(
            ToPayloadArray(message.PayloadMemory),
            message.MessageId,
            message.ContentType,
            message.CorrelationId,
            message.Subject,
            message.PartitionKey,
            message.SessionId,
            message.TimeToLive?.Ticks,
            SerializeUserProperties(message.UserProperties),
            entry.EnqueuedTime,
            null, // DLQ messages never expire
            null,
            MessageState.Active,
            0,
            null,
            null,
            reason,
            description);

    private static byte[] ToPayloadArray(ReadOnlyMemory<byte> payload) =>
        MemoryMarshal.TryGetArray(payload, out var segment) &&
        segment.Array is not null &&
        segment.Offset == 0 &&
        segment.Count == segment.Array.Length
            ? segment.Array
            : payload.ToArray();

    internal static Entry FromPersisted(LoadedMessage loaded)
    {
        var message = new Message
        {
            PayloadMemory = loaded.Message.Payload,
            MessageId = loaded.Message.MessageId,
            ContentType = loaded.Message.ContentType,
            CorrelationId = loaded.Message.CorrelationId,
            Subject = loaded.Message.Subject,
            PartitionKey = loaded.Message.PartitionKey,
            SessionId = loaded.Message.SessionId,
            TimeToLive = loaded.Message.TimeToLiveTicks is long ttl ? TimeSpan.FromTicks(ttl) : null,
            UserProperties = DeserializeUserProperties(loaded.Message.UserPropertiesJson),
            DeadLetterReason = loaded.Message.DeadLetterReason,
            DeadLetterDescription = loaded.Message.DeadLetterDescription,
        };
        return new Entry
        {
            Message = message,
            SequenceNumber = loaded.SequenceNumber,
            EnqueuedTime = loaded.Message.EnqueuedAt,
            ExpiresAt = loaded.Message.ExpiresAt,
            ScheduledFor = loaded.Message.ScheduledFor,
            State = loaded.Message.State,
            DeliveryCount = loaded.Message.DeliveryCount,
            LockToken = loaded.Message.LockToken,
            LockedUntil = loaded.Message.LockedUntil,
        };
    }

    private static string? SerializeUserProperties(Dictionary<string, object?> properties)
    {
        if (properties.Count == 0)
        {
            return null;
        }

        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (key, value) in properties)
            {
                writer.WritePropertyName(key);
                WriteProperty(writer, value);
            }
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static void WriteProperty(Utf8JsonWriter writer, object? value)
    {
        writer.WriteStartArray();
        switch (value)
        {
            case null:
                writer.WriteStringValue("n");
                writer.WriteNullValue();
                break;
            case string s:
                writer.WriteStringValue("s");
                writer.WriteStringValue(s);
                break;
            case bool b:
                writer.WriteStringValue("b");
                writer.WriteStringValue(b ? "1" : "0");
                break;
            case byte[] bytes:
                writer.WriteStringValue("x");
                writer.WriteStringValue(Convert.ToBase64String(bytes));
                break;
            case Guid g:
                writer.WriteStringValue("g");
                writer.WriteStringValue(g.ToString());
                break;
            case DateTimeOffset dto:
                writer.WriteStringValue("t");
                writer.WriteStringValue(dto.ToString("O", CultureInfo.InvariantCulture));
                break;
            case DateTime dt:
                writer.WriteStringValue("t");
                writer.WriteStringValue(new DateTimeOffset(dt).ToString("O", CultureInfo.InvariantCulture));
                break;
            case ulong ul:
                writer.WriteStringValue("u");
                writer.WriteStringValue(ul.ToString(CultureInfo.InvariantCulture));
                break;
            case sbyte or byte or short or ushort or int or uint or long:
                writer.WriteStringValue("i");
                writer.WriteStringValue(Convert.ToInt64(value, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture));
                break;
            case float or double:
                writer.WriteStringValue("d");
                writer.WriteStringValue(Convert.ToDouble(value, CultureInfo.InvariantCulture).ToString("R", CultureInfo.InvariantCulture));
                break;
            case decimal m:
                writer.WriteStringValue("m");
                writer.WriteStringValue(m.ToString(CultureInfo.InvariantCulture));
                break;
            default:
                // shortcut: uncommon property values use their string form until the broker needs their native types after recovery.
                writer.WriteStringValue("s");
                writer.WriteStringValue(Convert.ToString(value, CultureInfo.InvariantCulture));
                break;
        }
        writer.WriteEndArray();
    }

    private static Dictionary<string, object?> DeserializeUserProperties(string? json)
    {
        if (json is null)
        {
            return [];
        }

        var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(json));
        if (!reader.Read())
        {
            throw new JsonException("User properties must be a JSON object.");
        }

        if (reader.TokenType == JsonTokenType.Null)
        {
            if (reader.Read())
            {
                throw new JsonException("Additional content after user properties JSON.");
            }

            return [];
        }

        if (reader.TokenType != JsonTokenType.StartObject)
        {
            throw new JsonException("User properties must be a JSON object.");
        }

        var result = new Dictionary<string, object?>();
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (reader.Read())
                {
                    throw new JsonException("Additional content after user properties JSON.");
                }

                return result;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new JsonException("Expected a property name.");
            }

            var key = reader.GetString()!;
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
            {
                throw new JsonException("Expected an encoded property array.");
            }

            result[key] = DecodeProperty(ReadEncodedProperty(ref reader));
        }

        throw new JsonException("Unexpected end of user properties JSON.");
    }

    private static string?[] ReadEncodedProperty(ref Utf8JsonReader reader)
    {
        var values = new List<string?>(2);
        while (reader.Read())
        {
            switch (reader.TokenType)
            {
                case JsonTokenType.EndArray:
                    return [.. values];
                case JsonTokenType.String:
                    values.Add(reader.GetString());
                    break;
                case JsonTokenType.Null:
                    values.Add(null);
                    break;
                default:
                    throw new JsonException("Encoded property values must be strings or null.");
            }
        }

        throw new JsonException("Unterminated encoded property array.");
    }

    private static object? DecodeProperty(string?[] encoded) => encoded switch
    {
        ["n", _] => null,
        ["s", var v] => v,
        ["b", "1"] => true,
        ["b", _] => false,
        ["i", var v] => long.Parse(v!, CultureInfo.InvariantCulture),
        ["u", var v] => ulong.Parse(v!, CultureInfo.InvariantCulture),
        ["d", var v] => double.Parse(v!, CultureInfo.InvariantCulture),
        ["m", var v] => decimal.Parse(v!, CultureInfo.InvariantCulture),
        ["x", var v] => Convert.FromBase64String(v!),
        ["g", var v] => Guid.Parse(v!),
        ["t", var v] => DateTimeOffset.Parse(v!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        _ => encoded.Length > 1 ? encoded[1] : null,
    };

}
