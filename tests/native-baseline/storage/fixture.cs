#:project ../../../src/ServiceBusLite.Broker/ServiceBusLite.Broker.csproj
#:property PublishAot=false
#:property Nullable=enable
#:property ImplicitUsings=enable

using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;

return FixtureApplication.Run(args);

internal sealed record ExpectedMessage(
    string Queue,
    string MessageId,
    string? Subject,
    string? ContentType,
    string? CorrelationId,
    byte[] Payload,
    IReadOnlyDictionary<string, object?> UserProperties);

internal sealed record ManifestMessage(
    string Queue,
    long SequenceNumber,
    string MessageId,
    int PayloadLength,
    string PayloadSha256,
    string PayloadBase64);

internal sealed record FixtureManifest(
    int Version,
    string BrokerBaseline,
    DateTimeOffset BaseTimeUtc,
    int LockDurationSeconds,
    int ScheduleDelaySeconds,
    int DuplicateWindowSeconds,
    string LockCompleteToken,
    string LockExpireToken,
    IReadOnlyList<ManifestMessage> Messages);

internal sealed class ManualTimeProvider(DateTimeOffset start) : TimeProvider
{
    private DateTimeOffset _now = start;

    public override DateTimeOffset GetUtcNow() => _now;

    public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;

    public void Advance(TimeSpan delta) => _now += delta;
}

/// <summary>Hand-written AMQP 1.0 message sections; no AMQP library or codec is referenced.</summary>
internal static class WireMessageEncoder
{
    private static readonly byte[] NullValue = [0x40];

    public static byte[] Encode(string messageId, string? subject, string? contentType, string? correlationId,
        byte[] body, IReadOnlyDictionary<string, object?>? applicationProperties = null)
    {
        using var stream = new MemoryStream();
        stream.Write(PropertiesSection(messageId, subject, contentType, correlationId));
        if (applicationProperties is { Count: > 0 })
        {
            stream.Write(ApplicationPropertiesSection(applicationProperties));
        }

        stream.Write(DataSection(body));
        return stream.ToArray();
    }

    private static byte[] PropertiesSection(string messageId, string? subject, string? contentType, string? correlationId)
    {
        List<byte[]> fields =
        [
            EncodeString(messageId),
            NullValue,
            NullValue,
            subject is null ? NullValue : EncodeString(subject),
            NullValue,
            correlationId is null ? NullValue : EncodeString(correlationId),
            contentType is null ? NullValue : EncodeSymbol(contentType),
        ];
        while (ReferenceEquals(fields[^1], NullValue))
        {
            fields.RemoveAt(fields.Count - 1);
        }

        return DescribedSection(0x73, EncodeList(fields));
    }

    private static byte[] ApplicationPropertiesSection(IReadOnlyDictionary<string, object?> properties)
    {
        var entries = properties.OrderBy(pair => pair.Key, StringComparer.Ordinal).Select(pair =>
            Concat(EncodeString(pair.Key), EncodeValue(pair.Value))).ToArray();
        return DescribedSection(0x74, EncodeMap(entries));
    }

    private static byte[] DataSection(byte[] body) => DescribedSection(0x75, EncodeBinary(body));

    private static byte[] DescribedSection(byte descriptorCode, byte[] value) =>
        Concat([0x00, 0x53, descriptorCode], value);

    private static byte[] EncodeList(List<byte[]> fields)
    {
        var payload = Concat([.. fields]);
        return payload.Length + 1 <= byte.MaxValue && fields.Count <= byte.MaxValue
            ? Concat([0xC0, (byte)(payload.Length + 1), (byte)fields.Count], payload)
            : Concat([0xD0], EncodeUInt32((uint)(4 + payload.Length)),
                EncodeUInt32((uint)fields.Count), payload);
    }

    private static byte[] EncodeMap(byte[][] entries)
    {
        var payload = Concat([.. entries]);
        var elementCount = entries.Length * 2;
        return payload.Length + 1 <= byte.MaxValue && elementCount <= byte.MaxValue
            ? Concat([0xC1, (byte)(payload.Length + 1), (byte)elementCount], payload)
            : Concat([0xD1], EncodeUInt32((uint)(4 + payload.Length)),
                EncodeUInt32((uint)elementCount), payload);
    }

    private static byte[] EncodeValue(object? value) => value switch
    {
        null => NullValue,
        string text => EncodeString(text),
        bool flag => flag ? [0x41] : [0x42],
        long number => Concat([0x81], EncodeInt64(number)),
        byte[] bytes => EncodeBinary(bytes),
        _ => throw new NotSupportedException($"Unsupported synthetic application property type: {value.GetType().Name}."),
    };

    private static byte[] EncodeString(string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        return bytes.Length <= byte.MaxValue
            ? Concat([0xA1, (byte)bytes.Length], bytes)
            : Concat([0xB1], EncodeUInt32((uint)bytes.Length), bytes);
    }

    private static byte[] EncodeSymbol(string value)
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        return bytes.Length <= byte.MaxValue
            ? Concat([0xA3, (byte)bytes.Length], bytes)
            : Concat([0xB3], EncodeUInt32((uint)bytes.Length), bytes);
    }

    private static byte[] EncodeBinary(byte[] value) => value.Length <= byte.MaxValue
        ? Concat([0xA0, (byte)value.Length], value)
        : Concat([0xB0], EncodeUInt32((uint)value.Length), value);

    private static byte[] EncodeUInt32(uint value)
    {
        var bytes = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        return bytes;
    }

    private static byte[] EncodeInt64(long value)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(bytes, value);
        return bytes;
    }

    private static byte[] Concat(params byte[][] parts)
    {
        var length = 0;
        foreach (var part in parts)
        {
            length += part.Length;
        }

        var result = new byte[length];
        var offset = 0;
        foreach (var part in parts)
        {
            part.CopyTo(result, offset);
            offset += part.Length;
        }

        return result;
    }
}

internal static class FixtureData
{
    public const int Version = 1;
    public const string BaselineCommit = "fee79f6b4aacf7eb5200d68468ff7c7acf8690d4";
    public const string FidelityQueue = "native62-fidelity";
    public const string LockQueue = "native62-locks";
    public const string ScheduledQueue = "native62-scheduled";
    public const string DuplicateQueue = "native62-duplicates";
    public const string DuplicateMessageId = "dup-id";
    public const int LockDurationSeconds = 30;
    public const int ScheduleDelaySeconds = 300;
    public const int DuplicateWindowSeconds = 600;

    public static readonly DateTimeOffset BaseTime = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public static QueueOptions FidelityOptions() => new();

    public static QueueOptions LockOptions() => new()
    {
        LockDuration = TimeSpan.FromSeconds(LockDurationSeconds),
        MaxDeliveryCount = 3,
    };

    public static QueueOptions ScheduledOptions() => new();

    public static QueueOptions DuplicateOptions() => new()
    {
        RequiresDuplicateDetection = true,
        DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(DuplicateWindowSeconds),
    };

    public static IReadOnlyList<ExpectedMessage> FidelityMessages() =>
    [
        Wire(FidelityQueue, "wire-text", "native-baseline-62", "text/plain", "corr-text",
            Encoding.UTF8.GetBytes("servicebus-lite fee79f6 -> native 62"),
            new Dictionary<string, object?>
            {
                ["baseline"] = "fee79f6",
                ["count"] = 62L,
                ["binary"] = new byte[] { 0, 255 },
                ["flag"] = true,
            }),
        Wire(FidelityQueue, "wire-binary", "binary", "application/octet-stream", "corr-binary",
            DeterministicBytes(256, static index => (byte)index), new Dictionary<string, object?>()),
        Wire(FidelityQueue, "wire-empty", null, "application/octet-stream", null, [], new Dictionary<string, object?>()),
        Wire(FidelityQueue, "wire-large", "large", "application/octet-stream", "corr-large",
            DeterministicBytes(64 * 1024, static index => (byte)((index * 131 + 17) & 0xff)),
            new Dictionary<string, object?>()),
    ];

    private static byte[] DeterministicBytes(int length, Func<int, byte> value)
    {
        var bytes = new byte[length];
        for (var index = 0; index < length; index++)
        {
            bytes[index] = value(index);
        }

        return bytes;
    }

    public static IReadOnlyList<ExpectedMessage> LockMessages() =>
    [
        Wire(LockQueue, "lock-complete", "lock-complete", "application/octet-stream", null,
            Encoding.UTF8.GetBytes("locked before reopen"), new Dictionary<string, object?>()),
        Wire(LockQueue, "lock-expire", "lock-expire", "application/octet-stream", null,
            Encoding.UTF8.GetBytes("will expire after reopen"), new Dictionary<string, object?>()),
    ];

    public static IReadOnlyList<ExpectedMessage> ScheduledMessages() =>
    [
        Wire(ScheduledQueue, "scheduled-due", "scheduled", "application/octet-stream", null,
            Encoding.UTF8.GetBytes("scheduled before reopen"), new Dictionary<string, object?>()),
    ];

    public static IReadOnlyList<ExpectedMessage> DuplicateMessages() =>
    [
        Wire(DuplicateQueue, DuplicateMessageId, "duplicate-first", "application/octet-stream", null,
            Encoding.UTF8.GetBytes("accepted inside the duplicate window"), new Dictionary<string, object?>()),
    ];

    public static ExpectedMessage DuplicateAttempt() =>
        Wire(DuplicateQueue, DuplicateMessageId, "duplicate-attempt", "application/octet-stream", null,
            Encoding.UTF8.GetBytes("accepted only after the duplicate window"), new Dictionary<string, object?>());

    public static IReadOnlyList<ExpectedMessage> AllMessages() =>
    [
        .. FidelityMessages(),
        .. LockMessages(),
        .. ScheduledMessages(),
        .. DuplicateMessages(),
    ];

    public static Message ToBrokerMessage(ExpectedMessage expected) => new()
    {
        Payload = expected.Payload,
        MessageId = expected.MessageId,
        Subject = expected.Subject,
        ContentType = expected.ContentType,
        CorrelationId = expected.CorrelationId,
        UserProperties = expected.UserProperties.ToDictionary(
            pair => pair.Key,
            pair => pair.Value is byte[] bytes ? bytes.ToArray() : pair.Value),
    };

    public static ExpectedMessage Get(string queue, string messageId)
    {
        foreach (var expected in AllMessages())
        {
            if (expected.Queue == queue && expected.MessageId == messageId)
            {
                return expected;
            }
        }

        throw new InvalidOperationException($"No expected message '{messageId}' in queue '{queue}'.");
    }

    private static ExpectedMessage Wire(string queue, string messageId, string? subject, string? contentType,
        string? correlationId, byte[] body, IReadOnlyDictionary<string, object?> userProperties) => new(
        queue, messageId, subject, contentType, correlationId,
        WireMessageEncoder.Encode(messageId, subject, contentType, correlationId, body, userProperties),
        userProperties);
}

internal static class FixtureApplication
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
    };

    public static int Run(string[] args)
    {
        if (args is ["--help"] or ["-h"])
        {
            PrintUsage();
            return 0;
        }

        if (args.Length == 0)
        {
            return RunDisposableSelfTest();
        }

        if (args.Length is 2 or 4 && args[0] is "--generate" or "--verify")
        {
            var databasePath = Path.GetFullPath(args[1]);
            var manifestPath = args.Length == 4 && args[2] == "--manifest"
                ? Path.GetFullPath(args[3])
                : databasePath + ".manifest.json";
            if (args[0] == "--generate")
            {
                Generate(databasePath, manifestPath);
                Console.WriteLine($"Generated previous-broker database: {databasePath}");
                Console.WriteLine($"Manifest: {manifestPath}");
                return 0;
            }

            Verify(databasePath, manifestPath);
            return 0;
        }

        PrintUsage();
        return 2;
    }

    private static int RunDisposableSelfTest()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native62-storage-");
        try
        {
            var databasePath = Path.Combine(directory.FullName, "queues.db");
            var manifestPath = databasePath + ".manifest.json";
            Generate(databasePath, manifestPath);
            Verify(databasePath, manifestPath);
            Console.WriteLine("PASS disposable previous-broker SQLite fixture");
            return 0;
        }
        finally
        {
            try
            {
                directory.Delete(recursive: true);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }

    private static void PrintUsage()
    {
        Console.WriteLine("Usage:");
        Console.WriteLine("  fixture.cs");
        Console.WriteLine("  fixture.cs --generate PATH [--manifest PATH]");
        Console.WriteLine("  fixture.cs --verify PATH [--manifest PATH]");
    }

    private static void Generate(string databasePath, string manifestPath)
    {
        RequireParentDirectory(databasePath);
        RequireParentDirectory(manifestPath);
        foreach (var existing in new[]
                 {
                     databasePath, databasePath + "-wal", databasePath + "-shm", databasePath + "-journal",
                     manifestPath,
                 })
        {
            if (File.Exists(existing))
            {
                throw new InvalidOperationException($"Refusing to overwrite existing fixture file: {existing}");
            }
        }

        var clock = new ManualTimeProvider(FixtureData.BaseTime);
        var sequenceByQueueAndId = new Dictionary<(string Queue, string MessageId), long>();
        var lockCompleteToken = string.Empty;
        var lockExpireToken = string.Empty;

        using (var queue = new MessageQueue(FixtureData.FidelityQueue, databasePath,
                   FixtureData.FidelityOptions(), clock))
        {
            foreach (var expected in FixtureData.FidelityMessages())
            {
                var sequence = queue.Enqueue(FixtureData.ToBrokerMessage(expected));
                Require(sequence > 0, $"Could not enqueue '{expected.MessageId}'.");
                sequenceByQueueAndId[(expected.Queue, expected.MessageId)] = sequence;
            }
        }

        using (var queue = new MessageQueue(FixtureData.LockQueue, databasePath,
                   FixtureData.LockOptions(), clock))
        {
            foreach (var expected in FixtureData.LockMessages())
            {
                var sequence = queue.Enqueue(FixtureData.ToBrokerMessage(expected));
                Require(sequence > 0, $"Could not enqueue '{expected.MessageId}'.");
                sequenceByQueueAndId[(expected.Queue, expected.MessageId)] = sequence;
            }

            var complete = queue.Receive(ReceiveMode.PeekLock)
                ?? throw new InvalidOperationException("Could not lock 'lock-complete'.");
            Require(complete.MessageId == "lock-complete" && complete.DeliveryCount == 1 && complete.LockToken is not null,
                "Unexpected first lock delivery.");
            lockCompleteToken = complete.LockToken!;

            var expire = queue.Receive(ReceiveMode.PeekLock)
                ?? throw new InvalidOperationException("Could not lock 'lock-expire'.");
            Require(expire.MessageId == "lock-expire" && expire.DeliveryCount == 1 && expire.LockToken is not null,
                "Unexpected second lock delivery.");
            lockExpireToken = expire.LockToken!;
        }

        using (var queue = new MessageQueue(FixtureData.ScheduledQueue, databasePath,
                   FixtureData.ScheduledOptions(), clock))
        {
            var expected = FixtureData.ScheduledMessages().Single();
            var due = FixtureData.BaseTime.AddSeconds(FixtureData.ScheduleDelaySeconds);
            var sequence = queue.Schedule(FixtureData.ToBrokerMessage(expected), due);
            Require(sequence > 0, $"Could not schedule '{expected.MessageId}'.");
            sequenceByQueueAndId[(expected.Queue, expected.MessageId)] = sequence;
        }

        using (var queue = new MessageQueue(FixtureData.DuplicateQueue, databasePath,
                   FixtureData.DuplicateOptions(), clock))
        {
            var expected = FixtureData.DuplicateMessages().Single();
            var sequence = queue.Enqueue(FixtureData.ToBrokerMessage(expected));
            Require(sequence > 0, $"Could not enqueue '{expected.MessageId}'.");
            sequenceByQueueAndId[(expected.Queue, expected.MessageId)] = sequence;
            var duplicate = queue.Enqueue(FixtureData.ToBrokerMessage(FixtureData.DuplicateAttempt()));
            Require(duplicate == 0 && queue.Count == 1, "Duplicate message ID was accepted during generation.");
        }

        var manifestMessages = FixtureData.AllMessages().Select(expected =>
        {
            var sequence = sequenceByQueueAndId[(expected.Queue, expected.MessageId)];
            return new ManifestMessage(
                expected.Queue,
                sequence,
                expected.MessageId,
                expected.Payload.Length,
                Convert.ToHexString(SHA256.HashData(expected.Payload)),
                Convert.ToBase64String(expected.Payload));
        }).ToArray();

        var manifest = new FixtureManifest(
            FixtureData.Version,
            FixtureData.BaselineCommit,
            FixtureData.BaseTime,
            FixtureData.LockDurationSeconds,
            FixtureData.ScheduleDelaySeconds,
            FixtureData.DuplicateWindowSeconds,
            lockCompleteToken,
            lockExpireToken,
            manifestMessages);
        File.WriteAllText(manifestPath, JsonSerializer.Serialize(manifest, JsonOptions));
    }

    private static void Verify(string databasePath, string manifestPath)
    {
        Require(File.Exists(databasePath), $"Database does not exist: {databasePath}");
        Require(File.Exists(manifestPath), $"Manifest does not exist: {manifestPath}");
        var manifest = JsonSerializer.Deserialize<FixtureManifest>(
            File.ReadAllText(manifestPath), JsonOptions)
            ?? throw new InvalidOperationException("Manifest could not be decoded.");
        Require(manifest.Version == FixtureData.Version, "Unexpected manifest version.");
        Require(manifest.BrokerBaseline == FixtureData.BaselineCommit, "Unexpected broker baseline in manifest.");
        Require(manifest.BaseTimeUtc == FixtureData.BaseTime, "Unexpected base time in manifest.");
        Require(manifest.LockDurationSeconds == FixtureData.LockDurationSeconds &&
                manifest.ScheduleDelaySeconds == FixtureData.ScheduleDelaySeconds &&
                manifest.DuplicateWindowSeconds == FixtureData.DuplicateWindowSeconds,
            "Unexpected timing constants in manifest.");
        Require(!string.IsNullOrWhiteSpace(manifest.LockCompleteToken) &&
                !string.IsNullOrWhiteSpace(manifest.LockExpireToken),
            "Manifest is missing persisted lock tokens.");

        VerifyRawStorage(databasePath, manifest);
        VerifyFidelity(databasePath, manifest);
        VerifyLocks(databasePath, manifest);
        VerifyScheduled(databasePath, manifest);
        VerifyDuplicates(databasePath, manifest);
    }

    private static void VerifyRawStorage(string databasePath, FixtureManifest manifest)
    {
        var expectedByKey = FixtureData.AllMessages().ToDictionary(
            expected => (expected.Queue.ToUpperInvariant(), expected.MessageId));
        var manifestByKey = manifest.Messages.ToDictionary(
            message => (message.Queue.ToUpperInvariant(), message.MessageId));
        Require(expectedByKey.Count == manifest.Messages.Count && manifestByKey.Count == manifest.Messages.Count,
            "Manifest message list is incomplete or contains duplicates.");

        foreach (var (key, expected) in expectedByKey)
        {
            if (!manifestByKey.TryGetValue(key, out var entry))
            {
                throw new InvalidOperationException($"Manifest is missing '{expected.MessageId}'.");
            }

            Require(entry.PayloadLength == expected.Payload.Length &&
                    entry.PayloadBase64 == Convert.ToBase64String(expected.Payload) &&
                    entry.PayloadSha256 == Convert.ToHexString(SHA256.HashData(expected.Payload)),
                $"Manifest payload does not match deterministic fixture bytes for '{expected.MessageId}'.");
        }

        using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath,
            Mode = SqliteOpenMode.ReadWrite,
            Pooling = false,
            DefaultTimeout = 5,
        }.ToString());
        connection.Open();
        using (var integrity = connection.CreateCommand())
        {
            integrity.CommandText = "PRAGMA integrity_check;";
            Require(integrity.ExecuteScalar() is "ok", "SQLite integrity_check did not return ok.");
        }

        var hasPayloadTable = false;
        using (var tableCheck = connection.CreateCommand())
        {
            tableCheck.CommandText = """
                SELECT EXISTS(
                    SELECT 1 FROM sqlite_master
                    WHERE type = 'table' AND name = 'queue_message_payloads'
                );
                """;
            hasPayloadTable = Convert.ToInt64(tableCheck.ExecuteScalar(), CultureInfo.InvariantCulture) == 1;
        }

        using (var rows = connection.CreateCommand())
        {
            rows.CommandText = hasPayloadTable
                ? """
                    SELECT m.queue_name, m.sequence_number, typeof(p.payload), m.message_id, p.payload, length(m.payload)
                    FROM queue_messages AS m
                    LEFT JOIN queue_message_payloads AS p
                        ON p.queue_name = m.queue_name AND p.sequence_number = m.sequence_number
                    ORDER BY m.queue_name, m.sequence_number;
                    """
                : """
                    SELECT queue_name, sequence_number, typeof(payload), message_id, payload, -1
                    FROM queue_messages
                    ORDER BY queue_name, sequence_number;
                    """;
            using var reader = rows.ExecuteReader();
            var seen = new HashSet<(string Queue, string MessageId)>();
            while (reader.Read())
            {
                var queue = reader.GetString(0);
                var sequence = reader.GetInt64(1);
                var storageClass = reader.GetString(2);
                var messageId = reader.IsDBNull(3) ? null : reader.GetString(3);
                Require(storageClass == "blob", $"Payload for '{messageId}' is stored as {storageClass}, not blob.");
                if (messageId is null || !expectedByKey.TryGetValue((queue, messageId), out var expected))
                {
                    throw new InvalidOperationException($"Unexpected stored row '{queue}'/'{messageId}'.");
                }

                if (hasPayloadTable)
                {
                    Require(reader.GetInt64(5) == 0,
                        $"Inline placeholder payload for '{queue}'/'{messageId}' was not empty.");
                }

                Require(seen.Add((queue, messageId)), $"Duplicate stored row '{queue}'/'{messageId}'.");
                var sha = Convert.ToHexString(SHA256.HashData(expected.Payload));
                Require(manifestByKey[(queue, messageId!)].SequenceNumber == sequence,
                    $"Sequence number changed for '{messageId}'.");
                Require(manifestByKey[(queue, messageId!)].PayloadSha256 == sha,
                    $"Manifest payload hash changed for '{messageId}'.");
                var payload = reader.GetFieldValue<byte[]>(4);
                Require(payload.AsSpan().SequenceEqual(expected.Payload),
                    $"Stored BLOB bytes changed for '{queue}'/'{messageId}'.");
            }

            Require(seen.Count == expectedByKey.Count && seen.SetEquals(expectedByKey.Keys),
                "Stored message row set does not match the fixture manifest.");
        }

        if (hasPayloadTable)
        {
            using var payloadCount = connection.CreateCommand();
            payloadCount.CommandText = "SELECT COUNT(*) FROM queue_message_payloads;";
            Require(Convert.ToInt64(payloadCount.ExecuteScalar(), CultureInfo.InvariantCulture) == expectedByKey.Count,
                "Stored payload row count does not match the fixture manifest.");
        }

        using (var duplicate = connection.CreateCommand())
        {
            duplicate.CommandText = """
                SELECT COUNT(*) FROM duplicate_history
                WHERE entity_name = $queue AND message_id = $id AND expires_at = $expires;
                """;
            duplicate.Parameters.AddWithValue("$queue", FixtureData.DuplicateQueue.ToUpperInvariant());
            duplicate.Parameters.AddWithValue("$id", FixtureData.DuplicateMessageId);
            duplicate.Parameters.AddWithValue("$expires",
                FixtureData.BaseTime.AddSeconds(FixtureData.DuplicateWindowSeconds).UtcTicks);
            Require(Convert.ToInt64(duplicate.ExecuteScalar(), CultureInfo.InvariantCulture) == 1,
                "Duplicate history row was not preserved.");
        }

        Console.WriteLine(
            $"PASS wire BLOBs: {expectedByKey.Count} rows, typeof(payload)=blob, exact bytes and duplicate history");
    }

    private static void VerifyFidelity(string databasePath, FixtureManifest manifest)
    {
        var clock = new ManualTimeProvider(manifest.BaseTimeUtc);
        var expected = FixtureData.FidelityMessages();
        using var queue = new MessageQueue(FixtureData.FidelityQueue, databasePath,
            FixtureData.FidelityOptions(), clock);
        var snapshot = queue.Inspect();
        Require(snapshot.Counts == new QueueCounts(expected.Count, 0, 0, 0) &&
                snapshot.Messages.Count == expected.Count,
            "Fidelity queue counts changed after reopen.");
        AssertMessages(snapshot.Messages, expected, MessageState.Active, deliveryCount: 0);

        var peeked = queue.Peek(expected.Count);
        Require(peeked.Count == expected.Count, "Fidelity peek did not return every active message.");
        for (var index = 0; index < expected.Count; index++)
        {
            AssertReceived(peeked[index], expected[index], MessageState.Active, deliveryCount: 0);
        }

        var originalFirst = expected[0].Payload.ToArray();
        peeked[0].Payload[0] ^= 0xff;
        Require(queue.Peek(1).Single().Payload.AsSpan().SequenceEqual(originalFirst),
            "Mutating a peeked payload changed stored BLOB bytes.");

        for (var index = 0; index < expected.Count; index++)
        {
            var received = queue.Receive(ReceiveMode.ReceiveAndDelete)
                ?? throw new InvalidOperationException("Fidelity queue lost a message during receive.");
            AssertReceived(received, expected[index], MessageState.Active, deliveryCount: 0);
        }

        Require(queue.Count == 0, "Fidelity queue was not empty after receiving all messages.");
        Console.WriteLine("PASS fidelity reopen: exact wire BLOBs and typed properties survived");
    }

    private static void VerifyLocks(string databasePath, FixtureManifest manifest)
    {
        var clock = new ManualTimeProvider(manifest.BaseTimeUtc);
        var expected = FixtureData.LockMessages();
        using var queue = new MessageQueue(FixtureData.LockQueue, databasePath,
            FixtureData.LockOptions(), clock);
        Require(queue.Count == 0, "Locked messages became active before lock expiry.");
        var snapshot = queue.Inspect();
        Require(snapshot.Counts == new QueueCounts(0, 2, 0, 0) && snapshot.Messages.Count == 2,
            "Locked queue counts changed after reopen.");
        var lockDeadline = manifest.BaseTimeUtc.AddSeconds(FixtureData.LockDurationSeconds);
        AssertMessages(snapshot.Messages, expected, MessageState.Locked, deliveryCount: 1, lockedUntil: lockDeadline);
        var snapshotJson = JsonSerializer.Serialize(snapshot);
        Require(!snapshotJson.Contains(manifest.LockCompleteToken, StringComparison.Ordinal) &&
                !snapshotJson.Contains(manifest.LockExpireToken, StringComparison.Ordinal),
            "Inspect exposed a persisted lock token.");

        Require(queue.Complete(manifest.LockCompleteToken) == SettlementResult.Success,
            "Persisted lock token could not complete its message after reopen.");
        Require(queue.Complete(manifest.LockCompleteToken) == SettlementResult.LockLost,
            "Reusing the persisted lock token succeeded.");
        Require(queue.Inspect().Counts == new QueueCounts(0, 1, 0, 0),
            "Locked counts were wrong after completing one message.");

        clock.Advance(TimeSpan.FromSeconds(FixtureData.LockDurationSeconds) - TimeSpan.FromTicks(1));
        Require(queue.Receive(ReceiveMode.PeekLock) is null && queue.Inspect().Counts.Locked == 1,
            "Lock expired before its persisted deadline.");
        clock.Advance(TimeSpan.FromTicks(1));
        Require(queue.Count == 1, "Expired lock did not return its message to active state.");
        Require(queue.Complete(manifest.LockExpireToken) == SettlementResult.LockLost,
            "Expired persisted lock token was still accepted.");
        var redelivered = queue.Receive(ReceiveMode.PeekLock)
            ?? throw new InvalidOperationException("Expired lock was not redelivered.");
        Require(redelivered.MessageId == "lock-expire" && redelivered.DeliveryCount == 2 &&
                redelivered.LockedUntil == clock.GetUtcNow().AddSeconds(FixtureData.LockDurationSeconds),
            "Redelivery did not increment delivery count or issue a new lock deadline.");
        AssertReceived(redelivered, expected[1], MessageState.Locked, deliveryCount: 2,
            lockedUntil: clock.GetUtcNow().AddSeconds(FixtureData.LockDurationSeconds));
        Require(queue.Complete(redelivered.LockToken!) == SettlementResult.Success,
            "New lock token could not complete the redelivered message.");
        Require(queue.Count == 0 && queue.Inspect().Counts.Total == 0, "Locked queue was not empty.");
        Console.WriteLine("PASS lock recovery: token survived reopen, expiry redelivered once");
    }

    private static void VerifyScheduled(string databasePath, FixtureManifest manifest)
    {
        var clock = new ManualTimeProvider(manifest.BaseTimeUtc);
        var expected = FixtureData.ScheduledMessages().Single();
        var due = manifest.BaseTimeUtc.AddSeconds(FixtureData.ScheduleDelaySeconds);
        using var queue = new MessageQueue(FixtureData.ScheduledQueue, databasePath,
            FixtureData.ScheduledOptions(), clock);
        Require(queue.Receive(ReceiveMode.ReceiveAndDelete) is null,
            "Scheduled message was visible before its due time.");
        var snapshot = queue.Inspect();
        Require(snapshot.Counts == new QueueCounts(0, 0, 0, 1) && snapshot.Messages.Count == 1,
            "Scheduled queue counts changed after reopen.");
        AssertMessages(snapshot.Messages, [expected], MessageState.Scheduled, deliveryCount: 0, scheduledFor: due);

        clock.Advance(TimeSpan.FromSeconds(FixtureData.ScheduleDelaySeconds) - TimeSpan.FromTicks(1));
        Require(queue.Receive(ReceiveMode.PeekLock) is null && queue.Inspect().Counts.Scheduled == 1,
            "Scheduled message activated before its persisted deadline.");
        clock.Advance(TimeSpan.FromTicks(1));
        Require(queue.Count == 1, "Scheduled message did not activate at its deadline.");
        snapshot = queue.Inspect();
        Require(snapshot.Counts == new QueueCounts(1, 0, 0, 0) && snapshot.Messages.Count == 1,
            "Scheduled activation counts were wrong.");
        AssertMessages(snapshot.Messages, [expected], MessageState.Active, deliveryCount: 0);
        var received = queue.Receive(ReceiveMode.PeekLock)
            ?? throw new InvalidOperationException("Activated scheduled message was not deliverable.");
        AssertReceived(received, expected, MessageState.Locked, deliveryCount: 1,
            lockedUntil: clock.GetUtcNow() + queue.Options.LockDuration);
        Require(received.SequenceNumber == snapshot.Messages[0].SequenceNumber,
            "Scheduled message changed sequence number on activation.");
        Require(queue.Complete(received.LockToken!) == SettlementResult.Success && queue.Count == 0,
            "Activated scheduled message could not be completed.");
        Console.WriteLine("PASS scheduled recovery: hidden until persisted deadline, then activated once");
    }

    private static void VerifyDuplicates(string databasePath, FixtureManifest manifest)
    {
        var clock = new ManualTimeProvider(manifest.BaseTimeUtc);
        var first = FixtureData.DuplicateMessages().Single();
        var attempt = FixtureData.DuplicateAttempt();
        using var queue = new MessageQueue(FixtureData.DuplicateQueue, databasePath,
            FixtureData.DuplicateOptions(), clock);
        Require(queue.Count == 1, "Duplicate queue count changed after reopen.");
        Require(queue.Enqueue(FixtureData.ToBrokerMessage(attempt)) == 0 && queue.Count == 1,
            "Persisted duplicate history did not reject a repeated MessageId after reopen.");

        clock.Advance(TimeSpan.FromSeconds(FixtureData.DuplicateWindowSeconds) - TimeSpan.FromTicks(1));
        Require(queue.Enqueue(FixtureData.ToBrokerMessage(attempt)) == 0 && queue.Count == 1,
            "Duplicate history released before the persisted window boundary.");
        clock.Advance(TimeSpan.FromTicks(1));
        var acceptedSequence = queue.Enqueue(FixtureData.ToBrokerMessage(attempt));
        Require(acceptedSequence > 0 && queue.Count == 2,
            "Duplicate history did not release at the persisted window boundary.");

        var receivedFirst = queue.Receive(ReceiveMode.ReceiveAndDelete)
            ?? throw new InvalidOperationException("Original duplicate message was missing.");
        AssertReceived(receivedFirst, first, MessageState.Active, deliveryCount: 0);
        var receivedSecond = queue.Receive(ReceiveMode.ReceiveAndDelete)
            ?? throw new InvalidOperationException("Post-window message was missing.");
        Require(receivedSecond.SequenceNumber == acceptedSequence &&
                receivedSecond.MessageId == attempt.MessageId &&
                receivedSecond.Payload.AsSpan().SequenceEqual(attempt.Payload),
            "Post-window message did not retain its wire BLOB and sequence.");
        Require(queue.Count == 0, "Duplicate queue was not empty after draining.");
        Console.WriteLine("PASS duplicate recovery: history persisted, exact window boundary enforced");
    }

    private static void AssertMessages(IReadOnlyList<MessageSnapshot> actual, IReadOnlyList<ExpectedMessage> expected,
        MessageState state, int deliveryCount, DateTimeOffset? lockedUntil = null, DateTimeOffset? scheduledFor = null)
    {
        Require(actual.Count == expected.Count, "Snapshot message count mismatch.");
        for (var index = 0; index < expected.Count; index++)
        {
            var row = actual[index];
            var message = expected[index];
            Require(row.MessageId == message.MessageId && row.State == state &&
                    row.DeliveryCount == deliveryCount && row.Subject == message.Subject &&
                    row.ContentType == message.ContentType && row.CorrelationId == message.CorrelationId &&
                    row.LockedUntil == lockedUntil && row.ScheduledFor == scheduledFor &&
                    row.Payload is not null && row.Payload.AsSpan().SequenceEqual(message.Payload),
                $"Snapshot mismatch for '{message.MessageId}'.");
        }
    }

    private static void AssertReceived(ReceivedMessage actual, ExpectedMessage expected, MessageState state,
        int deliveryCount, DateTimeOffset? lockedUntil = null)
    {
        Require(actual.MessageId == expected.MessageId && actual.State == state &&
                actual.DeliveryCount == deliveryCount && actual.Subject == expected.Subject &&
                actual.ContentType == expected.ContentType && actual.CorrelationId == expected.CorrelationId &&
                actual.LockedUntil == lockedUntil &&
                actual.Payload.AsSpan().SequenceEqual(expected.Payload),
            $"Received message mismatch for '{expected.MessageId}': " +
            $"state={actual.State}/{state}, delivery={actual.DeliveryCount}/{deliveryCount}, " +
            $"subject={actual.Subject}/{expected.Subject}, contentType={actual.ContentType}/{expected.ContentType}, " +
            $"correlation={actual.CorrelationId}/{expected.CorrelationId}, " +
            $"lockedUntil={actual.LockedUntil:O}/{lockedUntil:O}, " +
            $"payloadLength={actual.Payload.Length}/{expected.Payload.Length}.");
        Require(actual.UserProperties.Count == expected.UserProperties.Count,
            $"User property count mismatch for '{expected.MessageId}'.");
        foreach (var (key, expectedValue) in expected.UserProperties)
        {
            Require(actual.UserProperties.TryGetValue(key, out var actualValue),
                $"Missing user property '{key}' for '{expected.MessageId}'.");
            var matches = expectedValue is byte[] expectedBytes && actualValue is byte[] actualBytes
                ? expectedBytes.AsSpan().SequenceEqual(actualBytes)
                : Equals(expectedValue, actualValue);
            Require(matches, $"User property '{key}' mismatch for '{expected.MessageId}'.");
        }
    }

    private static void RequireParentDirectory(string path)
    {
        var parent = Path.GetDirectoryName(path);
        if (string.IsNullOrEmpty(parent) || !Directory.Exists(parent))
        {
            throw new InvalidOperationException($"Parent directory does not exist for: {path}");
        }
    }

    private static void Require([DoesNotReturnIf(false)] bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }
}
