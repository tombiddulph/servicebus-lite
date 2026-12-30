using System.Globalization;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class SqliteQueueStoreTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}");

    public SqliteQueueStoreTests()
    {
        Directory.CreateDirectory(_directory);
    }

    public void Dispose()
    {
        if (Directory.Exists(_directory))
        {
            Directory.Delete(_directory, recursive: true);
        }

        GC.SuppressFinalize(this);
    }

    private string DatabasePath => Path.Combine(_directory, "queues.db");

    private static QueueOptions Detecting(TimeSpan? window = null) => new()
    {
        RequiresDuplicateDetection = true,
        DuplicateDetectionHistoryTimeWindow = window ?? TimeSpan.FromMinutes(10)
    };

    private static Message MessageWithProperties(string id, string? sessionId = null) => new()
    {
        Payload = [1, 2, 3, 4],
        MessageId = id,
        ContentType = "application/octet-stream",
        CorrelationId = "corr",
        Subject = "subject",
        PartitionKey = "pk",
        SessionId = sessionId,
        UserProperties = new Dictionary<string, object?>
        {
            ["text"] = "value",
            ["count"] = 42L,
        },
    };

    [Fact]
    public void Lifecycle_updates_do_not_rewrite_payload_or_properties()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var options = new QueueOptions { LockDuration = TimeSpan.FromSeconds(30) };
        using (var queue = new MessageQueue("orders", DatabasePath, options, clock))
        {
            Assert.True(queue.Enqueue(MessageWithProperties("first")) > 0);
            Assert.True(queue.Enqueue(MessageWithProperties("second")) > 0);

            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = DatabasePath,
                Pooling = false
            }.ToString());
            database.Open();
            using (var trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER lifecycle_only BEFORE UPDATE OF
                        payload, message_id, content_type, correlation_id, subject, partition_key,
                        session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                        scheduled_for, dead_letter_reason, dead_letter_description
                    ON queue_messages
                    BEGIN SELECT RAISE(ABORT, 'lifecycle update touched immutable columns'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            var first = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.NotNull(queue.RenewLock(first.LockToken!));
            Assert.Equal(SettlementResult.Success, queue.Abandon(first.LockToken!));

            var deferredSource = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Defer(deferredSource.LockToken!));
            var deferred = queue.RetrieveDeferred(deferredSource.SequenceNumber, ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Complete(deferred.LockToken!));

            var remaining = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal("second", remaining.MessageId);
            Assert.Equal(new byte[] { 1, 2, 3, 4 }, remaining.Payload);
            Assert.Equal("value", remaining.UserProperties["text"]);
            Assert.Equal(42L, remaining.UserProperties["count"]);
            Assert.Equal(SettlementResult.Success, queue.Complete(remaining.LockToken!));
        }

        using var reopened = new MessageQueue("orders", DatabasePath, options, clock);
        Assert.Equal(0, reopened.Count);
    }

    [Fact]
    public void Durable_payloads_are_isolated_and_round_trip_across_restart()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var original = Enumerable.Range(0, 250 * 1024).Select(index => (byte)(index % 251)).ToArray();
        var input = original.ToArray();
        var propertyBytes = new byte[] { 4, 5, 6 };
        long sequence;
        using (var queue = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            sequence = queue.Enqueue(new Message
            {
                Payload = input,
                MessageId = "large",
                UserProperties = new Dictionary<string, object?>
                {
                    ["text"] = "hello",
                    ["bytes"] = propertyBytes,
                },
            });
            input[0] ^= 0xff;
            propertyBytes[0] = 99;

            var peeked = Assert.Single(queue.Peek());
            Assert.Equal(original, peeked.Payload);
            Assert.Equal("hello", peeked.UserProperties["text"]);
            Assert.Equal(new byte[] { 4, 5, 6 }, (byte[])peeked.UserProperties["bytes"]!);
            peeked.Payload[0] ^= 0xff;
            ((byte[])peeked.UserProperties["bytes"]!)[0] = 99;
            Assert.Equal(original, Assert.Single(queue.Peek()).Payload);

            var locked = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(sequence, locked.SequenceNumber);
            locked.Payload[1] ^= 0xff;
            Assert.Equal(SettlementResult.Success, queue.Abandon(locked.LockToken!));
            Assert.Equal(original, Assert.Single(queue.Peek()).Payload);

            var deferred = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Defer(deferred.LockToken!));
            var retrieved = queue.RetrieveDeferred(sequence, ReceiveMode.PeekLock)!;
            retrieved.Payload[2] ^= 0xff;
            Assert.Equal(SettlementResult.Success, queue.Abandon(retrieved.LockToken!));
            Assert.Equal(original, Assert.Single(queue.Peek()).Payload);
        }

        using (var reopened = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            var peeked = Assert.Single(reopened.Peek());
            Assert.Equal(original, peeked.Payload);
            Assert.Equal("hello", peeked.UserProperties["text"]);
            Assert.Equal(new byte[] { 4, 5, 6 }, (byte[])peeked.UserProperties["bytes"]!);
            peeked.Payload[0] ^= 0xff;

            var locked = reopened.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(sequence, locked.SequenceNumber);
            Assert.Equal(original, locked.Payload);
            locked.Payload[3] ^= 0xff;
            Assert.Equal(SettlementResult.Success, reopened.Abandon(locked.LockToken!));
        }

        using (var final = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            var received = final.Receive(ReceiveMode.ReceiveAndDelete)!;
            Assert.Equal(sequence, received.SequenceNumber);
            Assert.Equal(original, received.Payload);
        }

        using (var empty = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            Assert.Equal(0, empty.Count);
        }
    }

    [Fact]
    public void Lifecycle_updates_after_restart_preserve_loaded_payload_without_copying_it()
    {
        const int payloadSize = 256 * 1024;
        const int cycles = 4;
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var original = Enumerable.Range(0, payloadSize).Select(index => (byte)(index % 239)).ToArray();
        using (var queue = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            queue.Enqueue(new Message
            {
                Payload = original,
                MessageId = "large",
                UserProperties = new Dictionary<string, object?> { ["text"] = "value" },
            });
        }

        using (var queue = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = DatabasePath,
                Pooling = false
            }.ToString());
            database.Open();
            using (var trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER lifecycle_only BEFORE UPDATE OF
                        payload, message_id, content_type, correlation_id, subject, partition_key,
                        session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                        scheduled_for, dead_letter_reason, dead_letter_description
                    ON queue_messages
                    BEGIN SELECT RAISE(ABORT, 'lifecycle update touched immutable columns'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            var warmup = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Abandon(warmup.LockToken!));
            var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
            var result = SettlementResult.Success;
            for (var index = 0; index < cycles; index++)
            {
                var delivery = queue.Receive(ReceiveMode.PeekLock)!;
                result = queue.Abandon(delivery.LockToken!);
            }
            var allocated = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
            Assert.Equal(SettlementResult.Success, result);
            Assert.True(allocated < cycles * (payloadSize + 128 * 1024),
                $"Receive/abandon allocated {allocated} bytes for {cycles} cycles of a {payloadSize}-byte payload.");

            var deferredSource = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Defer(deferredSource.LockToken!));
            var deferred = queue.RetrieveDeferred(deferredSource.SequenceNumber, ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Abandon(deferred.LockToken!));
        }

        using (var reopened = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            var peeked = Assert.Single(reopened.Peek());
            Assert.Equal(original, peeked.Payload);
            Assert.Equal("value", peeked.UserProperties["text"]);
            var received = reopened.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(original, received.Payload);
            Assert.Equal(SettlementResult.Success, reopened.Complete(received.LockToken!));
        }

        using var empty = new MessageQueue("orders", DatabasePath, options: null, clock);
        Assert.Equal(0, empty.Count);
    }

    [Fact]
    public void Session_lifecycle_batch_updates_do_not_rewrite_payload_or_properties()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var options = new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        };
        using var queue = new MessageQueue("session-orders", DatabasePath, options, clock);
        queue.Enqueue(MessageWithProperties("one", "s1"));
        Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
        Assert.True(queue.TryReceiveSession("s1", "owner", ReceiveMode.PeekLock, out var received));
        Assert.NotNull(received);

        using var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString());
        database.Open();
        using (var trigger = database.CreateCommand())
        {
            trigger.CommandText = """
                CREATE TRIGGER lifecycle_only BEFORE UPDATE OF
                    payload, message_id, content_type, correlation_id, subject, partition_key,
                    session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                    scheduled_for, dead_letter_reason, dead_letter_description
                ON queue_messages
                BEGIN SELECT RAISE(ABORT, 'lifecycle update touched immutable columns'); END;
                """;
            trigger.ExecuteNonQuery();
        }

        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.NotNull(queue.RenewSessionLock("s1", "owner"));
        Assert.Equal(SettlementResult.Success, queue.Defer(received!.LockToken!));
        var deferred = queue.RetrieveDeferredSession("s1", "owner", [received.SequenceNumber], ReceiveMode.PeekLock);
        Assert.NotNull(deferred);
        Assert.Equal(SettlementResult.Success, queue.Complete(Assert.Single(deferred!).LockToken!));
        Assert.Equal(0, queue.Inspect(maxMessages: 0).Counts.Total);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Legacy_text_timestamp_rows_are_migrated_to_integer_utc_ticks(bool hadSessionColumn)
    {
        var start = new DateTimeOffset(2026, 1, 1, 10, 0, 0, TimeSpan.Zero);
        var enqueued = start.AddTicks(1234567);
        var expires = start.AddMinutes(5).AddTicks(7654321);
        var scheduled = start.AddMinutes(1).AddTicks(2222222);
        var lockedUntil = start.AddSeconds(30).AddTicks(3333333);
        var sessionUpdated = start.AddSeconds(45).AddTicks(4444444);

        using (var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString()))
        {
            database.Open();
            using var create = database.CreateCommand();
            var sessionColumn = hadSessionColumn ? "session_id TEXT," : "";
            create.CommandText = $"""
                CREATE TABLE queue_sequences (
                    queue_name TEXT PRIMARY KEY,
                    last_value INTEGER NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE queue_messages (
                    queue_name TEXT NOT NULL,
                    sequence_number INTEGER NOT NULL,
                    payload BLOB NOT NULL,
                    message_id TEXT,
                    content_type TEXT,
                    correlation_id TEXT,
                    subject TEXT,
                    partition_key TEXT,
                    {sessionColumn}
                    time_to_live_ticks INTEGER,
                    user_properties TEXT,
                    enqueued_at TEXT NOT NULL,
                    expires_at TEXT,
                    scheduled_for TEXT,
                    state INTEGER NOT NULL,
                    delivery_count INTEGER NOT NULL,
                    lock_token TEXT,
                    locked_until TEXT,
                    dead_letter_reason TEXT,
                    dead_letter_description TEXT,
                    PRIMARY KEY (queue_name, sequence_number)
                ) WITHOUT ROWID;
                CREATE INDEX ix_queue_messages_state ON queue_messages (queue_name, state);
                CREATE TABLE duplicate_history (
                    entity_name TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    expires_at INTEGER NOT NULL,
                    PRIMARY KEY (entity_name, message_id)
                ) WITHOUT ROWID;
                CREATE INDEX ix_duplicate_history_expires ON duplicate_history (expires_at);
                CREATE TABLE queue_sessions (
                    queue_name TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    state BLOB,
                    state_updated_at TEXT,
                    PRIMARY KEY (queue_name, session_id)
                ) WITHOUT ROWID;
                INSERT INTO queue_sequences (queue_name, last_value) VALUES ('ORDERS', 3);
                """;
            create.ExecuteNonQuery();

            using var insert = database.CreateCommand();
            var sessionInsertColumn = hadSessionColumn ? "session_id, " : "";
            var sessionInsertValue = hadSessionColumn ? "$session_id, " : "";
            insert.CommandText = $"""
                INSERT INTO queue_messages (
                    queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                    subject, partition_key, {sessionInsertColumn}time_to_live_ticks, user_properties,
                    enqueued_at, expires_at, scheduled_for, state, delivery_count, lock_token,
                    locked_until, dead_letter_reason, dead_letter_description)
                VALUES (
                    'ORDERS', $sequence, $payload, $message_id, 'text/plain', 'corr',
                    'subject', 'pk', {sessionInsertValue}$ttl, $properties,
                    $enqueued, $expires, $scheduled, $state, $count, $token,
                    $locked, NULL, NULL);
                """;
            insert.Parameters.Add("$sequence", SqliteType.Integer);
            insert.Parameters.Add("$payload", SqliteType.Blob);
            insert.Parameters.Add("$message_id", SqliteType.Text);
            insert.Parameters.Add("$session_id", SqliteType.Text);
            insert.Parameters.Add("$ttl", SqliteType.Integer);
            insert.Parameters.Add("$properties", SqliteType.Text);
            insert.Parameters.Add("$enqueued", SqliteType.Text);
            insert.Parameters.Add("$expires", SqliteType.Text);
            insert.Parameters.Add("$scheduled", SqliteType.Text);
            insert.Parameters.Add("$state", SqliteType.Integer);
            insert.Parameters.Add("$count", SqliteType.Integer);
            insert.Parameters.Add("$token", SqliteType.Text);
            insert.Parameters.Add("$locked", SqliteType.Text);
            foreach (var row in new[]
                     {
                         (Sequence: 1L, Id: "active", Ttl: (long?)1000L, State: (int)MessageState.Active,
                             Count: 0, Token: (string?)null, Locked: (DateTimeOffset?)null,
                             Scheduled: (DateTimeOffset?)null, Session: "s1"),
                         (Sequence: 2L, Id: "scheduled", Ttl: (long?)null, State: (int)MessageState.Scheduled,
                             Count: 0, Token: (string?)null, Locked: (DateTimeOffset?)null,
                             Scheduled: scheduled, Session: (string?)null),
                         (Sequence: 3L, Id: "locked", Ttl: (long?)null, State: (int)MessageState.Locked,
                             Count: 2, Token: (string?)"token", Locked: lockedUntil,
                             Scheduled: (DateTimeOffset?)null, Session: (string?)null),
                     })
            {
                insert.Parameters["$sequence"].Value = row.Sequence;
                insert.Parameters["$payload"].Value = new byte[] { 9, 8, 7 };
                insert.Parameters["$message_id"].Value = row.Id;
                insert.Parameters["$session_id"].Value = (object?)row.Session ?? DBNull.Value;
                insert.Parameters["$ttl"].Value = row.Ttl is long ttl ? ttl : DBNull.Value;
                insert.Parameters["$properties"].Value = DBNull.Value;
                insert.Parameters["$enqueued"].Value = enqueued.ToString("O", CultureInfo.InvariantCulture);
                insert.Parameters["$expires"].Value = expires.ToString("O", CultureInfo.InvariantCulture);
                insert.Parameters["$scheduled"].Value = row.Scheduled is DateTimeOffset value
                    ? value.ToString("O", CultureInfo.InvariantCulture)
                    : DBNull.Value;
                insert.Parameters["$state"].Value = row.State;
                insert.Parameters["$count"].Value = row.Count;
                insert.Parameters["$token"].Value = (object?)row.Token ?? DBNull.Value;
                insert.Parameters["$locked"].Value = row.Locked is DateTimeOffset lockValue
                    ? lockValue.ToString("O", CultureInfo.InvariantCulture)
                    : DBNull.Value;
                insert.ExecuteNonQuery();
            }

            using var session = database.CreateCommand();
            session.CommandText = """
                INSERT INTO queue_sessions (queue_name, session_id, state, state_updated_at)
                VALUES ('ORDERS', 's1', $state, $updated);
                """;
            session.Parameters.AddWithValue("$state", new byte[] { 1, 2, 3 });
            session.Parameters.AddWithValue("$updated", sessionUpdated.ToString("O", CultureInfo.InvariantCulture));
            session.ExecuteNonQuery();
        }

        var clock = new FakeTimeProvider(start);
        var options = new QueueOptions { RequiresSession = true };
        using (var queue = new MessageQueue("orders", DatabasePath, options, clock))
        {
            var snapshot = queue.Inspect();
            Assert.Equal(new QueueCounts(1, 1, 0, 1), snapshot.Counts);
            var active = Assert.Single(snapshot.Messages, item => item.MessageId == "active");
            Assert.Equal(enqueued.UtcTicks, active.EnqueuedTime.UtcTicks);
            Assert.Equal(expires.UtcTicks, active.ExpiresAt!.Value.UtcTicks);
            Assert.Equal(new byte[] { 9, 8, 7 }, active.Payload);
            var scheduledMessage = Assert.Single(snapshot.Messages, item => item.MessageId == "scheduled");
            Assert.Equal(scheduled.UtcTicks, scheduledMessage.ScheduledFor!.Value.UtcTicks);
            var locked = Assert.Single(snapshot.Messages, item => item.MessageId == "locked");
            Assert.Equal(lockedUntil.UtcTicks, locked.LockedUntil!.Value.UtcTicks);
            Assert.Equal(2, locked.DeliveryCount);

            Assert.NotNull(queue.TryAcquireSession("s1", "owner"));
            Assert.True(queue.TryGetSessionState("s1", "owner", out var state));
            Assert.Equal(new byte[] { 1, 2, 3 }, state);
            Assert.Equal(["s1"], queue.GetMessageSessions(DateTimeOffset.MaxValue, 0, 100));
        }

        using var verify = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString());
        verify.Open();
        using var columns = verify.CreateCommand();
        columns.CommandText = "PRAGMA table_info(queue_messages);";
        using (var reader = columns.ExecuteReader())
        {
            var types = new Dictionary<string, string>();
            var defaults = new Dictionary<string, string?>();
            while (reader.Read())
            {
                string name = reader.GetString(1);
                types[name] = reader.GetString(2);
                defaults[name] = reader.IsDBNull(4) ? null : reader.GetString(4);
            }
            Assert.Equal("INTEGER", types["enqueued_at"]);
            Assert.Equal("INTEGER", types["expires_at"]);
            Assert.Equal("INTEGER", types["scheduled_for"]);
            Assert.Equal("INTEGER", types["locked_until"]);
            Assert.Equal("TEXT", types["session_id"]);
            Assert.Equal("X''", defaults["payload"]);
        }

        using var verifySessions = verify.CreateCommand();
        verifySessions.CommandText = "PRAGMA table_info(queue_sessions);";
        using (var reader = verifySessions.ExecuteReader())
        {
            var found = false;
            while (reader.Read())
            {
                if (reader.GetString(1) == "state_updated_at")
                {
                    found = true;
                    Assert.Equal("INTEGER", reader.GetString(2));
                }
            }
            Assert.True(found);
        }

        using var values = verify.CreateCommand();
        values.CommandText = """
            SELECT typeof(enqueued_at), typeof(expires_at), typeof(scheduled_for), typeof(locked_until)
            FROM queue_messages ORDER BY sequence_number;
            """;
        using var valuesReader = values.ExecuteReader();
        while (valuesReader.Read())
        {
            Assert.Equal("integer", valuesReader.GetString(0));
            Assert.NotEqual("text", valuesReader.GetString(1));
            Assert.NotEqual("text", valuesReader.GetString(2));
            Assert.NotEqual("text", valuesReader.GetString(3));
        }
    }

    [Fact]
    public void Duplicate_history_is_pruned_periodically_after_expiry()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using var queue = new MessageQueue("orders", DatabasePath, Detecting(TimeSpan.FromSeconds(10)), clock);
        for (var index = 0; index < 64; index++)
        {
            Assert.True(queue.Enqueue(MessageHelpers.New($"first-{index}")) > 0);
        }

        Assert.Equal(64L, CountDuplicateHistory());
        clock.Advance(TimeSpan.FromSeconds(11));
        for (var index = 0; index < 63; index++)
        {
            Assert.True(queue.Enqueue(MessageHelpers.New($"second-{index}")) > 0);
        }

        Assert.Equal(127L, CountDuplicateHistory());
        Assert.True(queue.Enqueue(MessageHelpers.New("second-63")) > 0);
        Assert.Equal(64L, CountDuplicateHistory());

        clock.Advance(TimeSpan.FromSeconds(11));
        Assert.True(queue.Enqueue(MessageHelpers.New("first-0")) > 0);
    }

    [Fact]
    public void Queued_activity_cannot_touch_a_recreated_entity_with_the_same_name()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(start);
        using var store = new SqliteQueueStore(DatabasePath);
        using var old = new MessageQueue("orders", null, store, sync: null, timeProvider: clock);
        var writes = 0;
        old.ActivityWriter = (_, _) => writes++;
        var delayed = new QueueActivity(old, start.AddMinutes(4).UtcTicks);
        Assert.True(old.DeleteEntity(() => true));
        using var replacement = new MessageQueue("orders", null, store, sync: null, timeProvider: clock);
        replacement.ActivityWriter = (_, _) => writes++;
        store.PersistActivity(delayed);
        Assert.Equal(0, writes);
        Assert.Equal(start, replacement.LastActivityUtc);
    }

    [Fact]
    public void Link_activity_uses_the_root_writer_on_attach_and_detach()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using var store = new SqliteQueueStore(DatabasePath);
        using var queue = new MessageQueue("orders", null, store, sync: null, timeProvider: clock);
        var timestamps = new List<long>();
        queue.ActivityWriter = (_, ticks) => timestamps.Add(ticks);
        clock.Advance(TimeSpan.FromMinutes(4));
        queue.DeadLetterQueue.LinkOpened();
        Assert.Equal(clock.GetUtcNow().UtcTicks, Assert.Single(timestamps));
        clock.Advance(TimeSpan.FromMinutes(30));
        Assert.True(queue.HasActiveLinks);
        queue.DeadLetterQueue.LinkClosed();
        Assert.False(queue.HasActiveLinks);
        Assert.Equal(2, timestamps.Count);
        Assert.Equal(clock.GetUtcNow().UtcTicks, timestamps[1]);
    }

    [Fact]
    public void Failed_detach_keeps_the_idle_window_and_allows_same_tick_persistence()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var store = new SqliteQueueStore(DatabasePath);
        var options = new QueueOptions { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) };
        using var queue = new MessageQueue("orders", options, store, sync: null, timeProvider: clock);
        queue.LinkOpened();
        clock.Advance(TimeSpan.FromMinutes(6));
        queue.ActivityWriter = (_, _) => throw new InvalidOperationException("test write failed");
        Assert.Throws<InvalidOperationException>(queue.LinkClosed);
        Assert.False(queue.HasActiveLinks);
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));
        var timestamps = new List<long>();
        queue.ActivityWriter = (_, ticks) => timestamps.Add(ticks);
        queue.Peek(1);
        queue.Peek(1);
        Assert.Equal(clock.GetUtcNow().UtcTicks, Assert.Single(timestamps));
    }

    [Fact]
    public void Activity_is_published_only_after_commit_and_can_retry_at_the_same_time()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(start);
        using var store = new SqliteQueueStore(DatabasePath);
        using var queue = new MessageQueue("orders", null, store, sync: null, timeProvider: clock);
        var writes = 0;
        queue.ActivityWriter = (_, _) => writes++;
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.Throws<InvalidOperationException>(() => store.RunInTransaction(() =>
        {
            queue.Peek(1);
            throw new InvalidOperationException("rollback");
        }));
        Assert.Equal(start, queue.LastActivityUtc);
        queue.Peek(1);
        Assert.Equal(2, writes);
        Assert.Equal(clock.GetUtcNow(), queue.LastActivityUtc);
    }

    [Fact]
    public void Durable_queue_supports_normal_and_full_synchronous_modes()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using (var queue = new MessageQueue("orders", DatabasePath, options: null, clock, SqliteSynchronousMode.Full))
        {
            Assert.True(queue.Enqueue(MessageHelpers.New("full")) > 0);
        }

        using (var queue = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            Assert.Equal("full", queue.Receive(ReceiveMode.ReceiveAndDelete)!.MessageId);
        }

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new MessageQueue("orders", DatabasePath, options: null, clock, (SqliteSynchronousMode)99));
    }

    [Fact]
    public void Legacy_inline_payloads_are_migrated_and_state_index_is_dropped_on_reopen()
    {
        var start = new DateTimeOffset(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
        var largePayload = Enumerable.Range(0, 64 * 1024).Select(i => (byte)(i % 251)).ToArray();
        var smallPayload = new byte[] { 10, 20, 30, 40 };

        using (var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString()))
        {
            database.Open();
            using var create = database.CreateCommand();
            create.CommandText = """
                CREATE TABLE queue_sequences (
                    queue_name TEXT PRIMARY KEY,
                    last_value INTEGER NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE queue_messages (
                    queue_name TEXT NOT NULL,
                    sequence_number INTEGER NOT NULL,
                    payload BLOB NOT NULL,
                    message_id TEXT,
                    content_type TEXT,
                    correlation_id TEXT,
                    subject TEXT,
                    partition_key TEXT,
                    session_id TEXT,
                    time_to_live_ticks INTEGER,
                    user_properties TEXT,
                    enqueued_at INTEGER NOT NULL,
                    expires_at INTEGER,
                    scheduled_for INTEGER,
                    state INTEGER NOT NULL,
                    delivery_count INTEGER NOT NULL,
                    lock_token TEXT,
                    locked_until INTEGER,
                    dead_letter_reason TEXT,
                    dead_letter_description TEXT,
                    PRIMARY KEY (queue_name, sequence_number)
                ) WITHOUT ROWID;
                CREATE INDEX ix_queue_messages_state ON queue_messages (queue_name, state);
                CREATE TABLE duplicate_history (
                    entity_name TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    expires_at INTEGER NOT NULL,
                    PRIMARY KEY (entity_name, message_id)
                ) WITHOUT ROWID;
                CREATE TABLE queue_sessions (
                    queue_name TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    state BLOB,
                    state_updated_at INTEGER,
                    PRIMARY KEY (queue_name, session_id)
                ) WITHOUT ROWID;
                INSERT INTO queue_sequences (queue_name, last_value) VALUES ('ORDERS', 3);
                """;
            create.ExecuteNonQuery();

            using var insert = database.CreateCommand();
            insert.CommandText = """
                INSERT INTO queue_messages (
                    queue_name, sequence_number, payload, message_id, enqueued_at, state, delivery_count)
                VALUES ('ORDERS', $seq, $payload, $id, $enqueued, 0, 0);
                """;
            insert.Parameters.Add("$seq", SqliteType.Integer);
            insert.Parameters.Add("$payload", SqliteType.Blob);
            insert.Parameters.Add("$id", SqliteType.Text);
            insert.Parameters.Add("$enqueued", SqliteType.Integer);
            foreach (var row in new[]
                     {
                         (Seq: 1L, Payload: largePayload, Id: "large"),
                         (Seq: 2L, Payload: smallPayload, Id: "small"),
                         (Seq: 3L, Payload: [], Id: "empty"),
                     })
            {
                insert.Parameters["$seq"].Value = row.Seq;
                insert.Parameters["$payload"].Value = row.Payload;
                insert.Parameters["$id"].Value = row.Id;
                insert.Parameters["$enqueued"].Value = start.UtcTicks;
                insert.ExecuteNonQuery();
            }
        }

        var clock = new FakeTimeProvider(start);
        using (var queue = new MessageQueue("orders", DatabasePath, options: null, clock))
        {
            using var verify = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = DatabasePath,
                Pooling = false
            }.ToString());
            verify.Open();
            using (var check = verify.CreateCommand())
            {
                check.CommandText = "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'ix_queue_messages_state';";
                Assert.Equal(0L, (long)check.ExecuteScalar()!);

                check.CommandText = "SELECT MAX(length(payload)) FROM queue_messages;";
                Assert.Equal(0L, (long)check.ExecuteScalar()!);

                check.CommandText = "SELECT COUNT(*) FROM queue_message_payloads;";
                Assert.Equal(2L, (long)check.ExecuteScalar()!);

                check.CommandText = """
                    CREATE TRIGGER forbid_payload_touch BEFORE UPDATE ON queue_message_payloads
                    BEGIN SELECT RAISE(ABORT, 'lifecycle update touched queue_message_payloads'); END;
                    """;
                check.ExecuteNonQuery();
            }

            var first = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal("large", first.MessageId);
            Assert.Equal(largePayload, first.Payload);
            Assert.NotNull(queue.RenewLock(first.LockToken!));
            Assert.Equal(SettlementResult.Success, queue.Abandon(first.LockToken!));

            first = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, queue.Complete(first.LockToken!));

            using (var dropTrigger = verify.CreateCommand())
            {
                dropTrigger.CommandText = "DROP TRIGGER forbid_payload_touch;";
                dropTrigger.ExecuteNonQuery();
            }

            var second = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal("small", second.MessageId);
            Assert.Equal(smallPayload, second.Payload);
            var updatedBytes = new byte[] { 77, 88, 99 };
            Assert.Equal(SettlementResult.Success, queue.Abandon(second.LockToken!, new Message
            {
                Payload = updatedBytes,
                MessageId = "small",
            }));

            var third = queue.Receive(ReceiveMode.ReceiveAndDelete)!;
            Assert.Equal("small", third.MessageId);
            Assert.Equal(updatedBytes, third.Payload);

            var fourth = queue.Receive(ReceiveMode.ReceiveAndDelete)!;
            Assert.Equal("empty", fourth.MessageId);
            Assert.Empty(fourth.Payload);

            using var orphans = verify.CreateCommand();
            orphans.CommandText = "SELECT COUNT(*) FROM queue_message_payloads;";
            Assert.Equal(0L, (long)orphans.ExecuteScalar()!);
        }
    }

    [Fact]
    public void Nested_RunInTransaction_uses_savepoints_and_rolls_back_inner_failures_cleanly()
    {
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new FakeTimeProvider(start);
        using var store = new SqliteQueueStore(DatabasePath);
        using var queue = new MessageQueue("orders", null, store, sync: null, timeProvider: clock);
        var activityWrites = 0;
        queue.ActivityWriter = (_, _) => activityWrites++;

        clock.Advance(TimeSpan.FromMinutes(1));
        store.RunInTransaction(() =>
        {
            Assert.True(queue.Enqueue(MessageHelpers.New("outer-1")) > 0);
            Assert.Throws<InvalidOperationException>(() => store.RunInTransaction(() =>
            {
                Assert.True(store.Insert("ORDERS", PersistedMessageCodec.ToPersisted(
                    new MessageQueue.Entry
                    {
                        Message = MessageHelpers.New("inner-rolled-back"),
                        EnqueuedTime = clock.GetUtcNow(),
                    }),
                    activity: new QueueActivity(queue, clock.GetUtcNow().AddMinutes(10).UtcTicks)) > 0);
                throw new InvalidOperationException("inner failure");
            }));
            Assert.True(queue.Enqueue(MessageHelpers.New("outer-2")) > 0);
        });

        Assert.Equal(start.AddMinutes(1), queue.LastActivityUtc);
        Assert.Equal(3, activityWrites);

        using var reopened = new MessageQueue("orders", DatabasePath, options: null, clock);
        var ids = reopened.Peek(10).Select(m => m.MessageId!).ToArray();
        Assert.Equal(["outer-1", "outer-2"], ids);

        Assert.Throws<InvalidOperationException>(() => store.RunInTransaction(() =>
        {
            store.RunInTransaction(() =>
            {
                Assert.True(store.Insert("ORDERS", PersistedMessageCodec.ToPersisted(
                    new MessageQueue.Entry
                    {
                        Message = MessageHelpers.New("inner-ok-outer-fail"),
                        EnqueuedTime = clock.GetUtcNow(),
                    })) > 0);
            });
            throw new InvalidOperationException("outer failure");
        }));

        using var afterOuterRollback = new MessageQueue("orders", DatabasePath, options: null, clock);
        Assert.Equal(["outer-1", "outer-2"], [.. afterOuterRollback.Peek(10).Select(m => m.MessageId!)]);
    }

    [Fact]
    public void Batched_ProcessDue_rolls_back_atomically_and_retains_deadlines_on_store_failure()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var options = new QueueOptions
        {
            LockDuration = TimeSpan.FromSeconds(10),
            DefaultTimeToLive = TimeSpan.FromSeconds(10),
        };
        using var queue = new MessageQueue("orders", DatabasePath, options, clock);
        for (var i = 0; i < 4; i++)
        {
            queue.Enqueue(MessageHelpers.New($"expiring-{i}", TimeSpan.FromSeconds(10)));
        }

        for (var i = 0; i < 4; i++)
        {
            queue.Schedule(MessageHelpers.New($"scheduled-{i}", TimeSpan.FromMinutes(10)),
                clock.GetUtcNow().AddSeconds(10));
        }

        using var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString());
        database.Open();
        using var sql = database.CreateCommand();
        sql.CommandText = """
            CREATE TRIGGER fail_mid_batch BEFORE DELETE ON queue_messages
            WHEN OLD.sequence_number = 3
            BEGIN
                SELECT RAISE(ABORT, 'simulated mid-batch failure');
            END;
            """;
        sql.ExecuteNonQuery();

        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Throws<SqliteException>(() => _ = queue.Count);

        // Zero in-memory mutations should have occurred before the rollback.
        sql.CommandText = "DROP TRIGGER fail_mid_batch;";
        sql.ExecuteNonQuery();

        var snapshot = queue.Inspect(maxMessages: 20);
        Assert.Equal(4, snapshot.Counts.Active);
        Assert.Equal(0, snapshot.Counts.Scheduled);
        Assert.All(snapshot.Messages, m => Assert.StartsWith("scheduled-", m.MessageId, StringComparison.Ordinal));
    }

    [Fact]
    public void ReceiveBatchForDelivery_ReleaseLocks_and_RenewLocks_persist_in_batches()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var options = new QueueOptions { LockDuration = TimeSpan.FromSeconds(30) };
        using (var queue = new MessageQueue("orders", DatabasePath, options, clock))
        {
            for (var i = 0; i < 10; i++)
            {
                queue.Enqueue(MessageHelpers.New($"msg-{i}"));
            }

            var batch = queue.ReceiveBatchForDelivery(ReceiveMode.PeekLock, 6);
            Assert.Equal(6, batch.Count);
            Assert.Equal(new QueueCounts(4, 6, 0, 0), queue.Inspect(maxMessages: 0).Counts);

            clock.Advance(TimeSpan.FromSeconds(10));
            var tokens = batch.Select(m => m.LockToken!).ToArray();
            var renewed = queue.RenewLocks(tokens);
            Assert.NotNull(renewed);
            Assert.All(renewed!, until => Assert.Equal(clock.GetUtcNow().AddSeconds(30), until));

            // Invalid token in batch leaves locks untouched.
            Assert.Null(queue.RenewLocks([tokens[0], "missing-token"]));

            // Release 4 of the 6 locked tokens back to Active in a single batch.
            queue.ReleaseLocks(tokens[2..]);
            Assert.Equal(new QueueCounts(8, 2, 0, 0), queue.Inspect(maxMessages: 0).Counts);

            // Receive remaining 8 active messages in ReceiveAndDelete mode in one batch.
            var deleted = queue.ReceiveBatchForDelivery(ReceiveMode.ReceiveAndDelete, 10);
            Assert.Equal(8, deleted.Count);
            Assert.Equal(new QueueCounts(0, 2, 0, 0), queue.Inspect(maxMessages: 0).Counts);
        }

        using var reopened = new MessageQueue("orders", DatabasePath, options, clock);
        Assert.Equal(new QueueCounts(0, 2, 0, 0), reopened.Inspect(maxMessages: 0).Counts);
        Assert.Equal(["msg-0", "msg-1"], [.. reopened.Inspect(MessageState.Locked).Messages.Select(m => m.MessageId!)]);
    }

    [Fact]
    public async Task Concurrent_writes_sharing_SqliteWriteGate_complete_without_busy_errors_and_cleanup_on_dispose()
    {
        const int storeIterations = 400;
        const int metadataIterations = 600;
        const int batchIterations = 250;
        string nonNormalizedPath = Path.Combine(_directory, ".", "queues.db");
        DateTimeOffset now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        Assert.False(SqliteWriteGate.IsTracked(DatabasePath));

        using var store = new SqliteQueueStore(DatabasePath);
        Assert.True(SqliteWriteGate.IsTracked(DatabasePath));
        Assert.True(SqliteWriteGate.IsTracked(nonNormalizedPath));

        using var secondLease = SqliteWriteGate.Acquire(nonNormalizedPath);
        using var secondConnection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = nonNormalizedPath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false,
            DefaultTimeout = SqliteQueueStore.BusyTimeoutSeconds,
        }.ToString());
        secondConnection.Open();
        using (var setup = secondConnection.CreateCommand())
        {
            SqliteQueueStore.ConfigureBusyTimeout(setup);
            using (secondLease.EnterScope())
            {
                SqliteQueueStore.ConfigureWal(setup, SqliteSynchronousMode.Normal);
                setup.CommandText = """
                    CREATE TABLE IF NOT EXISTS external_metadata (
                        key TEXT PRIMARY KEY,
                        counter INTEGER NOT NULL
                    ) WITHOUT ROWID;
                    INSERT INTO external_metadata (key, counter) VALUES ('orders', 0);
                    """;
                setup.ExecuteNonQuery();
            }
        }

        using var startGate = new ManualResetEventSlim(false);
        var storeWriter = Task.Run(() =>
        {
            startGate.Wait();
            for (int i = 0; i < storeIterations; i++)
            {
                PersistedMessage persisted = PersistedMessageCodec.ToPersisted(new MessageQueue.Entry
                {
                    Message = MessageWithProperties($"store-{i}", sessionId: $"s-{i % 4}"),
                    EnqueuedTime = now.AddMilliseconds(i),
                });
                long seq = store.Insert("ORDERS", persisted);
                store.UpdateLifecycle("ORDERS", seq, MessageState.Locked, 1, $"lock-{i}", now.AddSeconds(30));
                store.SaveSession("ORDERS", $"s-{i % 4}", [(byte)(i & 0xFF)], now.AddMilliseconds(i));
                store.Delete("ORDERS", seq);
            }
        });

        var batchAndExclusiveWriter = Task.Run(() =>
        {
            startGate.Wait();
            for (int i = 0; i < batchIterations; i++)
            {
                PersistedMessage persisted = PersistedMessageCodec.ToPersisted(new MessageQueue.Entry
                {
                    Message = MessageHelpers.New($"batch-{i}"),
                    EnqueuedTime = now.AddMilliseconds(i),
                });
                store.RunInTransaction(() =>
                {
                    StoreBatchResult result = store.InsertBatch(
                        [],
                        [new StoreBatchInsert("BATCH", persisted, ProbeIndex: null)]);
                    Assert.Single(result.Sequences);
                });

                if (i % 25 == 0)
                {
                    // Verify re-entrant acquisition on the same thread while holding WithExclusive.
                    int entered = store.WithExclusive(() =>
                    {
                        using (secondLease.EnterScope())
                        {
                            Assert.True(secondLease.IsHeldByCurrentThread);
                            return 1;
                        }
                    });
                    Assert.Equal(1, entered);
                }
            }
        });

        var metadataWriter = Task.Run(() =>
        {
            startGate.Wait();
            using var update = secondConnection.CreateCommand();
            update.CommandText = "UPDATE external_metadata SET counter = counter + 1 WHERE key = 'orders';";
            for (int i = 0; i < metadataIterations; i++)
            {
                using (secondLease.EnterScope())
                {
                    using var transaction = secondConnection.BeginTransaction();
                    update.Transaction = transaction;
                    update.ExecuteNonQuery();
                    transaction.Commit();
                }
            }
        });

        startGate.Set();
        await Task.WhenAll(storeWriter, batchAndExclusiveWriter, metadataWriter).WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(batchIterations, store.Load("BATCH").Count);
        Assert.Empty(store.Load("ORDERS"));

        using (var verify = secondConnection.CreateCommand())
        {
            verify.CommandText = "SELECT counter FROM external_metadata WHERE key = 'orders';";
            Assert.Equal((long)metadataIterations, (long)verify.ExecuteScalar()!);
        }

        // Disposing the first holder keeps the path tracked until the second lease is also disposed.
        store.Dispose();
        Assert.True(SqliteWriteGate.IsTracked(DatabasePath));

        secondConnection.Dispose();
        secondLease.Dispose();
        secondLease.Dispose(); // Idempotent double-dispose must not underflow ref-count.
        Assert.False(SqliteWriteGate.IsTracked(DatabasePath));
        Assert.False(SqliteWriteGate.IsTracked(nonNormalizedPath));
    }

    [Fact]
    public void External_exclusive_lock_without_SqliteWriteGate_surfaces_sqlite_busy_after_timeout()
    {
        DateTimeOffset now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        using var store = new SqliteQueueStore(DatabasePath);
        PersistedMessage initial = PersistedMessageCodec.ToPersisted(new MessageQueue.Entry
        {
            Message = MessageHelpers.New("initial"),
            EnqueuedTime = now,
        });
        Assert.Equal(1L, store.Insert("ORDERS", initial));

        using var external = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false,
        }.ToString());
        external.Open();

        using (var begin = external.CreateCommand())
        {
            begin.CommandText = "BEGIN EXCLUSIVE;";
            begin.ExecuteNonQuery();
        }

        try
        {
            SqliteException ex = Assert.Throws<SqliteException>(() => store.Insert("ORDERS", initial));
            Assert.Equal(5, ex.SqliteErrorCode);
        }
        finally
        {
            using var rollback = external.CreateCommand();
            rollback.CommandText = "ROLLBACK;";
            rollback.ExecuteNonQuery();
        }

        Assert.Equal(2L, store.Insert("ORDERS", initial));
    }

    private long CountDuplicateHistory()
    {
        using var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = DatabasePath,
            Pooling = false
        }.ToString());
        database.Open();
        using var command = database.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM duplicate_history;";
        return (long)command.ExecuteScalar()!;
    }
}
