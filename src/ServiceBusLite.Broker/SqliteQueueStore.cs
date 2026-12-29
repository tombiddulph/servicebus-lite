using System.Globalization;
using Microsoft.Data.Sqlite;

namespace ServiceBusLite.Broker;

/// <summary>SQLite WAL durability trade-off: NORMAL syncs at checkpoints, FULL syncs each commit.</summary>
public enum SqliteSynchronousMode
{
    /// <summary>Sync the WAL at checkpoints. Survives process crashes; an OS or power failure may roll back recent commits.</summary>
    Normal,

    /// <summary>Sync the WAL on every commit, at the cost of an extra flush per write.</summary>
    Full,
}

/// <summary>Durable snapshot of a message row, independent of its sequence number.</summary>
internal sealed record PersistedMessage(
    byte[] Payload,
    string? MessageId,
    string? ContentType,
    string? CorrelationId,
    string? Subject,
    string? PartitionKey,
    string? SessionId,
    long? TimeToLiveTicks,
    string? UserPropertiesJson,
    DateTimeOffset EnqueuedAt,
    DateTimeOffset? ExpiresAt,
    DateTimeOffset? ScheduledFor,
    MessageState State,
    int DeliveryCount,
    string? LockToken,
    DateTimeOffset? LockedUntil,
    string? DeadLetterReason,
    string? DeadLetterDescription);

/// <summary>A persisted message row paired with its sequence number.</summary>
internal sealed record LoadedMessage(long SequenceNumber, PersistedMessage Message);

/// <summary>Lifecycle fields changed by receive, abandon, defer, renewal, and deferred retrieval.</summary>
internal readonly record struct LifecycleUpdate(long Sequence, MessageState State, int DeliveryCount, string? LockToken,
    DateTimeOffset? LockedUntil);

/// <summary>Durable session state; session leases are held by live links only.</summary>
internal sealed record PersistedSession(string SessionId, byte[]? State, DateTimeOffset? StateUpdatedAt);

/// <summary>
/// Row-per-message SQLite store, keyed by queue name so several queues can share one file.
/// Every operation commits its own transaction before returning; sequence numbers are
/// allocated from a per-queue counter so they never repeat after a restart.
/// </summary>
internal sealed class SqliteQueueStore : IDisposable
{
    private const string Schema = """
        CREATE TABLE IF NOT EXISTS queue_sequences (
            queue_name TEXT PRIMARY KEY,
            last_value INTEGER NOT NULL
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS queue_messages (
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

        CREATE TABLE IF NOT EXISTS duplicate_history (
            entity_name TEXT NOT NULL,
            message_id TEXT NOT NULL,
            expires_at INTEGER NOT NULL,
            PRIMARY KEY (entity_name, message_id)
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS queue_sessions (
            queue_name TEXT NOT NULL,
            session_id TEXT NOT NULL,
            state BLOB,
            state_updated_at INTEGER,
            PRIMARY KEY (queue_name, session_id)
        ) WITHOUT ROWID;
        """;

    private const string SchemaIndexes = """
        CREATE INDEX IF NOT EXISTS ix_queue_messages_state
            ON queue_messages (queue_name, state);

        CREATE INDEX IF NOT EXISTS ix_duplicate_history_expires
            ON duplicate_history (expires_at);
        """;

    private const int DuplicateHistoryPruneInterval = 64;

    private readonly Lock _gate = new();
    private readonly SqliteConnection _connection;
    private readonly List<SqliteCommand> _cachedCommands = [];
    private readonly SqliteCommand _allocateSequence;
    private readonly SqliteCommand _insertRow;
    private readonly SqliteCommand _updateLifecycle;
    private readonly SqliteCommand _updateLifecycleAndMessage;
    private readonly SqliteCommand _deleteRow;
    private readonly SqliteCommand _deleteAvailable;
    private readonly SqliteCommand _deleteActiveBefore;
    private readonly SqliteCommand _findDuplicate;
    private readonly SqliteCommand _recordDuplicate;
    private readonly SqliteCommand _pruneDuplicateHistory;
    private readonly SqliteCommand _loadMessages;
    private readonly SqliteCommand _loadSessions;
    private readonly SqliteCommand _saveSession;
    private readonly SqliteCommand _deleteSession;
    private readonly SqliteCommand _getLastSequence;
    private SqliteTransaction? _transaction;
    private List<QueueActivity>? _pendingActivity;
    private int _duplicateHistoryWrites;

    public SqliteQueueStore(string databasePath, SqliteSynchronousMode synchronous = SqliteSynchronousMode.Normal)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        if (!Enum.IsDefined(synchronous))
        {
            throw new ArgumentOutOfRangeException(nameof(synchronous));
        }

        _connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false,
            DefaultTimeout = 5,
        }.ToString());
        try
        {
            _connection.Open();
            using var command = _connection.CreateCommand();
            ConfigureWal(command, synchronous);
            EnsureSchema(_connection);
            _allocateSequence = PrepareCommand("""
                INSERT INTO queue_sequences(queue_name, last_value)
                VALUES ($queue, 1)
                ON CONFLICT(queue_name) DO UPDATE SET last_value = last_value + 1
                RETURNING last_value;
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
            });
            _insertRow = PrepareCommand("""
                INSERT INTO queue_messages (
                    queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                    subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                    scheduled_for, state, delivery_count, lock_token, locked_until,
                    dead_letter_reason, dead_letter_description)
                VALUES (
                    $queue, $sequence, $payload, $message_id, $content_type, $correlation_id,
                    $subject, $partition_key, $session_id, $ttl, $user_properties, $enqueued_at, $expires_at,
                    $scheduled_for, $state, $delivery_count, $lock_token, $locked_until,
                    $dl_reason, $dl_description);
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
                AddParameter(parameters, "$sequence", SqliteType.Integer);
                AddParameter(parameters, "$payload", SqliteType.Blob);
                AddParameter(parameters, "$message_id", SqliteType.Text);
                AddParameter(parameters, "$content_type", SqliteType.Text);
                AddParameter(parameters, "$correlation_id", SqliteType.Text);
                AddParameter(parameters, "$subject", SqliteType.Text);
                AddParameter(parameters, "$partition_key", SqliteType.Text);
                AddParameter(parameters, "$session_id", SqliteType.Text);
                AddParameter(parameters, "$ttl", SqliteType.Integer);
                AddParameter(parameters, "$user_properties", SqliteType.Text);
                AddParameter(parameters, "$enqueued_at", SqliteType.Integer);
                AddParameter(parameters, "$expires_at", SqliteType.Integer);
                AddParameter(parameters, "$scheduled_for", SqliteType.Integer);
                AddParameter(parameters, "$state", SqliteType.Integer);
                AddParameter(parameters, "$delivery_count", SqliteType.Integer);
                AddParameter(parameters, "$lock_token", SqliteType.Text);
                AddParameter(parameters, "$locked_until", SqliteType.Integer);
                AddParameter(parameters, "$dl_reason", SqliteType.Text);
                AddParameter(parameters, "$dl_description", SqliteType.Text);
            });
            _updateLifecycle = PrepareCommand("""
                UPDATE queue_messages SET
                    state = $state, delivery_count = $delivery_count,
                    lock_token = $lock_token, locked_until = $locked_until
                WHERE queue_name = $queue AND sequence_number = $sequence;
                """, parameters =>
            {
                AddParameter(parameters, "$state", SqliteType.Integer);
                AddParameter(parameters, "$delivery_count", SqliteType.Integer);
                AddParameter(parameters, "$lock_token", SqliteType.Text);
                AddParameter(parameters, "$locked_until", SqliteType.Integer);
                AddParameter(parameters, "$queue", SqliteType.Text);
                AddParameter(parameters, "$sequence", SqliteType.Integer);
            });
            _updateLifecycleAndMessage = PrepareCommand("""
                UPDATE queue_messages SET
                    state = $state, delivery_count = $delivery_count,
                    lock_token = $lock_token, locked_until = $locked_until,
                    payload = $payload, user_properties = $user_properties
                WHERE queue_name = $queue AND sequence_number = $sequence;
                """, parameters =>
            {
                AddParameter(parameters, "$state", SqliteType.Integer);
                AddParameter(parameters, "$delivery_count", SqliteType.Integer);
                AddParameter(parameters, "$lock_token", SqliteType.Text);
                AddParameter(parameters, "$locked_until", SqliteType.Integer);
                AddParameter(parameters, "$payload", SqliteType.Blob);
                AddParameter(parameters, "$user_properties", SqliteType.Text);
                AddParameter(parameters, "$queue", SqliteType.Text);
                AddParameter(parameters, "$sequence", SqliteType.Integer);
            });
            _deleteRow = PrepareCommand(
                "DELETE FROM queue_messages WHERE queue_name = $queue AND sequence_number = $sequence;",
                parameters =>
                {
                    AddParameter(parameters, "$queue", SqliteType.Text);
                    AddParameter(parameters, "$sequence", SqliteType.Integer);
                });
            _deleteAvailable = PrepareCommand("""
                DELETE FROM queue_messages
                WHERE queue_name = $queue AND sequence_number = $sequence AND state = $active
                  AND delivery_count = $count AND enqueued_at = $enqueued AND lock_token IS NULL;
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
                AddParameter(parameters, "$active", SqliteType.Integer);
                AddParameter(parameters, "$sequence", SqliteType.Integer);
                AddParameter(parameters, "$count", SqliteType.Integer);
                AddParameter(parameters, "$enqueued", SqliteType.Integer);
            });
            _deleteActiveBefore = PrepareCommand("""
                DELETE FROM queue_messages
                WHERE queue_name = $queue AND sequence_number = $sequence AND state = $active
                  AND enqueued_at < $before AND lock_token IS NULL;
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
                AddParameter(parameters, "$active", SqliteType.Integer);
                AddParameter(parameters, "$before", SqliteType.Integer);
                AddParameter(parameters, "$sequence", SqliteType.Integer);
            });
            _findDuplicate = PrepareCommand("""
                SELECT expires_at FROM duplicate_history
                WHERE entity_name = $key AND message_id = $message_id;
                """, parameters =>
            {
                AddParameter(parameters, "$key", SqliteType.Text);
                AddParameter(parameters, "$message_id", SqliteType.Text);
            });
            _recordDuplicate = PrepareCommand("""
                INSERT INTO duplicate_history (entity_name, message_id, expires_at)
                VALUES ($key, $message_id, $expires_at)
                ON CONFLICT(entity_name, message_id) DO UPDATE SET expires_at = excluded.expires_at;
                """, parameters =>
            {
                AddParameter(parameters, "$key", SqliteType.Text);
                AddParameter(parameters, "$message_id", SqliteType.Text);
                AddParameter(parameters, "$expires_at", SqliteType.Integer);
            });
            _pruneDuplicateHistory = PrepareCommand(
                "DELETE FROM duplicate_history WHERE expires_at <= $now;",
                parameters =>
                {
                    AddParameter(parameters, "$now", SqliteType.Integer);
                });
            _loadMessages = PrepareCommand("""
                SELECT sequence_number, payload, message_id, content_type, correlation_id,
                       subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at,
                       expires_at, scheduled_for, state, delivery_count, lock_token, locked_until,
                       dead_letter_reason, dead_letter_description
                FROM queue_messages WHERE queue_name = $queue ORDER BY sequence_number;
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
            });
            _loadSessions = PrepareCommand("""
                SELECT session_id, state, state_updated_at
                FROM queue_sessions WHERE queue_name = $queue ORDER BY session_id;
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
            });
            _saveSession = PrepareCommand("""
                INSERT INTO queue_sessions (queue_name, session_id, state, state_updated_at)
                VALUES ($queue, $session, $state, $updated)
                ON CONFLICT(queue_name, session_id) DO UPDATE SET
                    state = excluded.state, state_updated_at = excluded.state_updated_at;
                """, parameters =>
            {
                AddParameter(parameters, "$queue", SqliteType.Text);
                AddParameter(parameters, "$session", SqliteType.Text);
                AddParameter(parameters, "$state", SqliteType.Blob);
                AddParameter(parameters, "$updated", SqliteType.Integer);
            });
            _deleteSession = PrepareCommand(
                "DELETE FROM queue_sessions WHERE queue_name = $queue AND session_id = $session;",
                parameters =>
                {
                    AddParameter(parameters, "$queue", SqliteType.Text);
                    AddParameter(parameters, "$session", SqliteType.Text);
                });
            _getLastSequence = PrepareCommand(
                "SELECT COALESCE(MAX(last_value), 0) FROM queue_sequences WHERE queue_name = $queue;",
                parameters =>
                {
                    AddParameter(parameters, "$queue", SqliteType.Text);
                });
        }
        catch
        {
            DisposeCommands();
            _connection.Dispose();
            throw;
        }
    }

    internal static void ConfigureWal(SqliteCommand command, SqliteSynchronousMode synchronous)
    {
        command.CommandText = "PRAGMA journal_mode=WAL;";
        command.ExecuteNonQuery();
        command.CommandText =
            synchronous == SqliteSynchronousMode.Full
                ? "PRAGMA synchronous=FULL;"
                : "PRAGMA synchronous=NORMAL;";
        command.ExecuteNonQuery();
    }

    internal static void EnsureSchema(SqliteConnection connection)
    {
        using (var command = connection.CreateCommand())
        {
            command.CommandText = Schema;
            command.ExecuteNonQuery();
        }

        var messageColumns = ReadColumns(connection, "queue_messages");
        if (!messageColumns.ContainsKey("session_id"))
        {
            using var migrate = connection.CreateCommand();
            migrate.CommandText = "ALTER TABLE queue_messages ADD COLUMN session_id TEXT;";
            migrate.ExecuteNonQuery();
            messageColumns["session_id"] = "TEXT";
        }

        var sessionColumns = ReadColumns(connection, "queue_sessions");
        var migrateMessages = NeedsIntegerTimestamps(messageColumns,
            ["enqueued_at", "expires_at", "scheduled_for", "locked_until"]);
        var migrateSessions = NeedsIntegerTimestamps(sessionColumns, ["state_updated_at"]);
        if (migrateMessages || migrateSessions)
        {
            connection.CreateFunction<string, long>("sbl_iso_to_utc_ticks",
                value => DateTimeOffset.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).UtcTicks,
                isDeterministic: true);
            using var transaction = connection.BeginTransaction();
            if (migrateMessages)
            {
                MigrateQueueMessages(connection, transaction);
            }

            if (migrateSessions)
            {
                MigrateQueueSessions(connection, transaction);
            }

            transaction.Commit();
        }

        using var indexes = connection.CreateCommand();
        indexes.CommandText = SchemaIndexes;
        indexes.ExecuteNonQuery();
    }

    private static Dictionary<string, string> ReadColumns(SqliteConnection connection, string table)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"PRAGMA table_info({table});";
        var columns = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            columns[reader.GetString(1)] = reader.IsDBNull(2) ? string.Empty : reader.GetString(2);
        }

        return columns;
    }

    private static bool NeedsIntegerTimestamps(Dictionary<string, string> columns, string[] timestampColumns)
    {
        foreach (var name in timestampColumns)
        {
            if (!columns.TryGetValue(name, out var type) || !type.Contains("INT", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static void MigrateQueueMessages(SqliteConnection connection, SqliteTransaction transaction)
    {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            ALTER TABLE queue_messages RENAME TO queue_messages_legacy;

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

            INSERT INTO queue_messages (
                queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                scheduled_for, state, delivery_count, lock_token, locked_until,
                dead_letter_reason, dead_letter_description)
            SELECT
                queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                subject, partition_key, session_id, time_to_live_ticks, user_properties,
                sbl_iso_to_utc_ticks(enqueued_at),
                CASE WHEN expires_at IS NULL THEN NULL ELSE sbl_iso_to_utc_ticks(expires_at) END,
                CASE WHEN scheduled_for IS NULL THEN NULL ELSE sbl_iso_to_utc_ticks(scheduled_for) END,
                state, delivery_count, lock_token,
                CASE WHEN locked_until IS NULL THEN NULL ELSE sbl_iso_to_utc_ticks(locked_until) END,
                dead_letter_reason, dead_letter_description
            FROM queue_messages_legacy;

            DROP TABLE queue_messages_legacy;
            """;
        command.ExecuteNonQuery();
    }

    private static void MigrateQueueSessions(SqliteConnection connection, SqliteTransaction transaction)
    {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            ALTER TABLE queue_sessions RENAME TO queue_sessions_legacy;

            CREATE TABLE queue_sessions (
                queue_name TEXT NOT NULL,
                session_id TEXT NOT NULL,
                state BLOB,
                state_updated_at INTEGER,
                PRIMARY KEY (queue_name, session_id)
            ) WITHOUT ROWID;

            INSERT INTO queue_sessions (queue_name, session_id, state, state_updated_at)
            SELECT queue_name, session_id, state,
                CASE WHEN state_updated_at IS NULL THEN NULL ELSE sbl_iso_to_utc_ticks(state_updated_at) END
            FROM queue_sessions_legacy;

            DROP TABLE queue_sessions_legacy;
            """;
        command.ExecuteNonQuery();
    }

    private SqliteCommand PrepareCommand(string sql, Action<SqliteParameterCollection> addParameters)
    {
        var command = _connection.CreateCommand();
        command.CommandText = sql;
        addParameters(command.Parameters);
        command.Prepare();
        _cachedCommands.Add(command);
        return command;
    }

    private static SqliteParameter AddParameter(SqliteParameterCollection parameters, string name, SqliteType type)
    {
        var parameter = parameters.Add(name, type);
        parameter.Value = DBNull.Value;
        return parameter;
    }

    /// <summary>
    /// Runs an operation while holding the store gate so no transaction or statement is in flight.
    /// Used by broker snapshot restore to swap durable state between live writes.
    /// </summary>
    internal T WithExclusive<T>(Func<T> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        lock (_gate)
        {
            if (_transaction is not null)
            {
                throw new InvalidOperationException("A transaction is already active on this store.");
            }

            return action();
        }
    }

    /// <summary>
    /// Runs several store operations as one SQLite transaction. Calls made on the same
    /// thread join the active transaction instead of committing independently.
    /// </summary>
    public void RunInTransaction(Action action)
    {
        ArgumentNullException.ThrowIfNull(action);
        RunInTransaction(_ => action());
    }

    // Reload metadata commands must use the same connection and commit as backlog moves.
    internal void RunInTransaction(Action<SqliteTransaction> action)
    {
        lock (_gate)
        {
            if (_transaction is not null)
            {
                throw new InvalidOperationException("A transaction is already active on this store.");
            }

            using var transaction = _connection.BeginTransaction();
            _transaction = transaction;
            try
            {
                action(transaction);
                transaction.Commit();
                if (_pendingActivity is not null)
                {
                    foreach (var activity in _pendingActivity)
                    {
                        activity.Publish();
                    }
                }
            }
            catch
            {
                try
                {
                    transaction.Rollback();
                }
                catch
                {
                }
                throw;
            }
            finally
            {
                _transaction = null;
                _pendingActivity = null;
            }
        }
    }

    private T WithTransaction<T>(Func<SqliteTransaction, T> action)
    {
        if (_transaction is { } active)
        {
            return action(active);
        }

        using var transaction = _connection.BeginTransaction();
        var result = action(transaction);
        transaction.Commit();
        return result;
    }

    // Publish only after commit: a rolled-back transaction must not suppress a retry
    // at the same broker time. Publish only advances an atomic counter, never a queue lock.
    private void Committed(QueueActivity activity)
    {
        if (_transaction is null)
        {
            activity.Publish();
        }
        else
        {
            (_pendingActivity ??= []).Add(activity);
        }
    }

    internal void PersistActivity(QueueActivity activity)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                activity.Write(transaction);
                return true;
            });
            Committed(activity);
        }
    }

    /// <summary>Inserts a new row, allocating the next sequence number. Returns zero when a duplicate probe rejects it.</summary>
    public long Insert(
        string queueName,
        PersistedMessage message,
        DuplicateProbe? duplicate = null,
        QueueActivity? activity = null
    )
    {
        lock (_gate)
        {
            var result = WithTransaction(transaction =>
            {
                activity?.Write(transaction);
                if (duplicate is not null && !AcceptProbe(duplicate, transaction))
                {
                    return 0;
                }

                var sequence = AllocateSequence(queueName, transaction);
                InsertRow(transaction, queueName, sequence, message);
                return sequence;
            });
            if (activity is { } update)
            {
                Committed(update);
            }
            return result;
        }
    }

    public void UpdateLifecycle(string queueName, long sequence, MessageState state, int deliveryCount,
        string? lockToken, DateTimeOffset? lockedUntil)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                var command = _updateLifecycle;
                command.Transaction = transaction;
                command.Parameters[0].Value = (int)state;
                command.Parameters[1].Value = deliveryCount;
                command.Parameters[2].Value = (object?)lockToken ?? DBNull.Value;
                command.Parameters[3].Value = lockedUntil is DateTimeOffset until ? until.UtcTicks : DBNull.Value;
                command.Parameters[4].Value = queueName;
                command.Parameters[5].Value = sequence;
                command.ExecuteNonQuery();
                return true;
            });
        }
    }

    public void UpdateLifecycleAndMessage(string queueName, long sequence, PersistedMessage message)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                var command = _updateLifecycleAndMessage;
                command.Transaction = transaction;
                var parameters = command.Parameters;
                parameters[0].Value = (int)message.State;
                parameters[1].Value = message.DeliveryCount;
                parameters[2].Value = (object?)message.LockToken ?? DBNull.Value;
                parameters[3].Value = message.LockedUntil is DateTimeOffset lockedUntil ? lockedUntil.UtcTicks : DBNull.Value;
                parameters[4].Value = message.Payload;
                parameters[5].Value = (object?)message.UserPropertiesJson ?? DBNull.Value;
                parameters[6].Value = queueName;
                parameters[7].Value = sequence;
                command.ExecuteNonQuery();
                return true;
            });
        }
    }

    public void UpdateLifecycleBatch(string queueName, IReadOnlyList<LifecycleUpdate> updates)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                var command = _updateLifecycle;
                command.Transaction = transaction;
                command.Parameters[4].Value = queueName;
                foreach (var update in updates)
                {
                    command.Parameters[0].Value = (int)update.State;
                    command.Parameters[1].Value = update.DeliveryCount;
                    command.Parameters[2].Value = (object?)update.LockToken ?? DBNull.Value;
                    command.Parameters[3].Value = update.LockedUntil is DateTimeOffset lockedUntil
                        ? lockedUntil.UtcTicks : DBNull.Value;
                    command.Parameters[5].Value = update.Sequence;
                    command.ExecuteNonQuery();
                }

                return true;
            });
        }
    }

    public void Delete(string queueName, long sequence)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                DeleteExistingRow(transaction, queueName, sequence);
                return true;
            });
        }
    }

    public void DeleteBatch(string queueName, IReadOnlyList<long> sequences)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                var command = _deleteRow;
                command.Transaction = transaction;
                command.Parameters[0].Value = queueName;
                foreach (var id in sequences)
                {
                    command.Parameters[1].Value = id;
                    command.ExecuteNonQuery();
                }

                return true;
            });
        }
    }

    public List<long> DeleteAvailable(string queueName, IReadOnlyList<RemovalPreview.Candidate> candidates)
    {
        lock (_gate)
        {
            return WithTransaction(transaction =>
            {
                var command = _deleteAvailable;
                command.Transaction = transaction;
                command.Parameters[0].Value = queueName;
                command.Parameters[1].Value = (int)MessageState.Active;
                var removed = new List<long>(candidates.Count);
                foreach (var item in candidates)
                {
                    command.Parameters[2].Value = item.Sequence;
                    command.Parameters[3].Value = item.DeliveryCount;
                    command.Parameters[4].Value = item.EnqueuedAt.UtcTicks;
                    if (command.ExecuteNonQuery() == 1)
                    {
                        removed.Add(item.Sequence);
                    }
                }

                return removed;
            });
        }
    }

    public List<long> DeleteActiveBefore(string queueName, IReadOnlyList<long> sequences,
        DateTimeOffset beforeEnqueueTime)
    {
        lock (_gate)
        {
            return WithTransaction(transaction =>
            {
                var command = _deleteActiveBefore;
                command.Transaction = transaction;
                command.Parameters[0].Value = queueName;
                command.Parameters[1].Value = (int)MessageState.Active;
                command.Parameters[2].Value = beforeEnqueueTime.UtcTicks;
                var removed = new List<long>(sequences.Count);
                foreach (var sequence in sequences)
                {
                    command.Parameters[3].Value = sequence;
                    if (command.ExecuteNonQuery() == 1)
                    {
                        removed.Add(sequence);
                    }
                }

                return removed;
            });
        }
    }

    /// <summary>Atomically removes the source row and inserts a dead-lettered copy, returning its new sequence.</summary>
    public long MoveToDeadLetter(string sourceQueue, long sourceSequence, string dlqQueue, PersistedMessage message,
        QueueActivity? activity = null)
    {
        lock (_gate)
        {
            var result = WithTransaction(transaction =>
            {
                var sequence = AllocateSequence(dlqQueue, transaction);
                DeleteExistingRow(transaction, sourceQueue, sourceSequence);
                InsertRow(transaction, dlqQueue, sequence, message);
                activity?.Write(transaction);
                return sequence;
            });
            if (activity is { } update)
            {
                Committed(update);
            }
            return result;
        }
    }

    /// <summary>Removes every stored message and resets the counter for a queue.</summary>
    public void DeleteAll(string queueName, string deadLetterQueue)
    {
        lock (_gate)
        {
            WithTransaction(transaction =>
            {
                DeleteAll(transaction, queueName, deadLetterQueue);
                return true;
            });
        }
    }

    public StoreBatchResult InsertBatch(IReadOnlyList<DuplicateProbe> probes, IReadOnlyList<StoreBatchInsert> messages,
        (string Queue, long Sequence)? consumed = null, bool keepConsumedWhenNoMessages = false,
        Dictionary<MessageQueue, QueueActivity>? activity = null)
    {
        lock (_gate)
        {
            var active = _transaction;
            using var owned = active is null ? _connection.BeginTransaction() : null;
            var transaction = active ?? owned!;
            var savepoint = active is not null && keepConsumedWhenNoMessages ? "forward_move" : null;
            if (savepoint is not null)
            {
                ExecuteSql(transaction, $"SAVEPOINT {savepoint};");
            }

            try
            {
                if (consumed is { } source && !keepConsumedWhenNoMessages)
                {
                    DeleteConsumed(transaction, source);
                }

                var accepted = new bool[probes.Count];
                for (var index = 0; index < probes.Count; index++)
                {
                    accepted[index] = probes[index].DependsOn is { } dependency && !accepted[dependency]
                        ? false
                        : AcceptProbe(probes[index], transaction);
                }

                var sequences = new long[messages.Count];
                var inserted = 0;
                for (var index = 0; index < messages.Count; index++)
                {
                    var item = messages[index];
                    if (item.ProbeIndex is { } probe && !accepted[probe])
                    {
                        continue;
                    }

                    sequences[index] = AllocateSequence(item.Queue, transaction);
                    InsertRow(transaction, item.Queue, sequences[index], item.Message);
                    inserted++;
                }

                var consumedRemoved = consumed is null;
                if (consumed is { } keptSource && keepConsumedWhenNoMessages)
                {
                    if (inserted == 0)
                    {
                        if (savepoint is not null)
                        {
                            ExecuteSql(transaction, $"ROLLBACK TO SAVEPOINT {savepoint};");
                            ExecuteSql(transaction, $"RELEASE SAVEPOINT {savepoint};");
                        }
                        else
                        {
                            owned?.Rollback();
                        }
                        return new StoreBatchResult(new long[messages.Count], accepted, ConsumedRemoved: false);
                    }
                    DeleteConsumed(transaction, keptSource);
                    consumedRemoved = true;
                }
                if (activity is not null)
                {
                    foreach (var update in activity.Values)
                    {
                        update.Write(transaction);
                    }
                }
                if (savepoint is not null)
                {
                    ExecuteSql(transaction, $"RELEASE SAVEPOINT {savepoint};");
                }

                owned?.Commit();
                if (activity is not null)
                {
                    foreach (var update in activity.Values)
                    {
                        Committed(update);
                    }
                }
                return new StoreBatchResult(sequences, accepted, consumedRemoved);
            }
            catch
            {
                if (savepoint is not null)
                {
                    try
                    {
                        ExecuteSql(transaction, $"ROLLBACK TO SAVEPOINT {savepoint};");
                        ExecuteSql(transaction, $"RELEASE SAVEPOINT {savepoint};");
                    }
                    catch
                    {
                    }
                }
                throw;
            }
        }
    }

    private void ExecuteSql(SqliteTransaction transaction, string sql)
    {
        using var command = _connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private void DeleteConsumed(SqliteTransaction transaction, (string Queue, long Sequence) source)
    {
        if (DeleteExistingRow(transaction, source.Queue, source.Sequence) != 1)
        {
            throw new InvalidOperationException("The scheduled message is no longer stored.");
        }
    }

    private int DeleteExistingRow(SqliteTransaction transaction, string queue, long sequence)
    {
        var delete = _deleteRow;
        delete.Transaction = transaction;
        delete.Parameters[0].Value = queue;
        delete.Parameters[1].Value = sequence;
        return delete.ExecuteNonQuery();
    }

    private bool AcceptProbe(DuplicateProbe probe, SqliteTransaction transaction)
    {
        var find = _findDuplicate;
        find.Transaction = transaction;
        find.Parameters[0].Value = probe.Key;
        find.Parameters[1].Value = probe.MessageId;
        var existing = find.ExecuteScalar();
        if (existing is long expiresAt && expiresAt > probe.Now.UtcTicks)
        {
            return false;
        }

        var record = _recordDuplicate;
        record.Transaction = transaction;
        record.Parameters[0].Value = probe.Key;
        record.Parameters[1].Value = probe.MessageId;
        record.Parameters[2].Value = probe.ExpiresAt.UtcTicks;
        record.ExecuteNonQuery();

        if ((++_duplicateHistoryWrites & (DuplicateHistoryPruneInterval - 1)) == 0)
        {
            var prune = _pruneDuplicateHistory;
            prune.Transaction = transaction;
            prune.Parameters[0].Value = probe.Now.UtcTicks;
            prune.ExecuteNonQuery();
        }

        return true;
    }

    internal static void DeleteAll(SqliteTransaction transaction, string queueName, string deadLetterQueue)
    {
        using var command = transaction.Connection!.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = """
            DELETE FROM queue_messages WHERE queue_name IN ($queue, $dead_letters);
            DELETE FROM queue_sequences WHERE queue_name IN ($queue, $dead_letters);
            DELETE FROM duplicate_history WHERE entity_name IN ($queue, $dead_letters);
            DELETE FROM queue_sessions WHERE queue_name IN ($queue, $dead_letters);
            """;
        command.Parameters.AddWithValue("$queue", queueName);
        command.Parameters.AddWithValue("$dead_letters", deadLetterQueue);
        command.ExecuteNonQuery();
    }

    public IReadOnlyList<LoadedMessage> Load(string queueName)
    {
        lock (_gate)
        {
            var command = _loadMessages;
            command.Transaction = _transaction;
            command.Parameters[0].Value = queueName;
            var rows = new List<LoadedMessage>();
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var sequence = reader.GetInt64(0);
                var message = new PersistedMessage(
                    reader.GetFieldValue<byte[]>(1),
                    ReadNullableString(reader, 2),
                    ReadNullableString(reader, 3),
                    ReadNullableString(reader, 4),
                    ReadNullableString(reader, 5),
                    ReadNullableString(reader, 6),
                    ReadNullableString(reader, 7),
                    reader.IsDBNull(8) ? null : reader.GetInt64(8),
                    ReadNullableString(reader, 9),
                    ReadTime(reader.GetInt64(10)),
                    ReadNullableTime(reader, 11),
                    ReadNullableTime(reader, 12),
                    (MessageState)reader.GetInt32(13),
                    reader.GetInt32(14),
                    ReadNullableString(reader, 15),
                    ReadNullableTime(reader, 16),
                    ReadNullableString(reader, 17),
                    ReadNullableString(reader, 18));
                rows.Add(new LoadedMessage(sequence, message));
            }
            return rows;
        }
    }

    public IReadOnlyList<PersistedSession> LoadSessions(string queueName)
    {
        lock (_gate)
        {
            var command = _loadSessions;
            command.Transaction = _transaction;
            command.Parameters[0].Value = queueName;
            using var reader = command.ExecuteReader();
            var sessions = new List<PersistedSession>();
            while (reader.Read())
            {
                sessions.Add(new PersistedSession(
                    reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1),
                    ReadNullableTime(reader, 2)));
            }
            return sessions;
        }
    }

    public void SaveSession(string queueName, string sessionId, byte[] state, DateTimeOffset updatedAt)
    {
        lock (_gate)
        {
            var command = _saveSession;
            command.Transaction = _transaction;
            command.Parameters[0].Value = queueName;
            command.Parameters[1].Value = sessionId;
            command.Parameters[2].Value = state;
            command.Parameters[3].Value = updatedAt.UtcTicks;
            command.ExecuteNonQuery();
        }
    }

    public void DeleteSession(string queueName, string sessionId)
    {
        lock (_gate)
        {
            var command = _deleteSession;
            command.Transaction = _transaction;
            command.Parameters[0].Value = queueName;
            command.Parameters[1].Value = sessionId;
            command.ExecuteNonQuery();
        }
    }

    public long GetLastSequence(string queueName)
    {
        lock (_gate)
        {
            var command = _getLastSequence;
            command.Transaction = _transaction;
            command.Parameters[0].Value = queueName;
            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            DisposeCommands();
            _connection.Dispose();
        }
    }

    private void DisposeCommands()
    {
        foreach (var command in _cachedCommands)
        {
            command.Dispose();
        }

        _cachedCommands.Clear();
    }

    private long AllocateSequence(string queueName, SqliteTransaction transaction)
    {
        var allocate = _allocateSequence;
        allocate.Transaction = transaction;
        allocate.Parameters[0].Value = queueName;
        return Convert.ToInt64(allocate.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private void InsertRow(SqliteTransaction transaction, string queueName, long sequence, PersistedMessage message)
    {
        var command = _insertRow;
        command.Transaction = transaction;
        var p = command.Parameters;
        p[0].Value = queueName;
        p[1].Value = sequence;
        p[2].Value = message.Payload;
        p[3].Value = (object?)message.MessageId ?? DBNull.Value;
        p[4].Value = (object?)message.ContentType ?? DBNull.Value;
        p[5].Value = (object?)message.CorrelationId ?? DBNull.Value;
        p[6].Value = (object?)message.Subject ?? DBNull.Value;
        p[7].Value = (object?)message.PartitionKey ?? DBNull.Value;
        p[8].Value = (object?)message.SessionId ?? DBNull.Value;
        p[9].Value = message.TimeToLiveTicks is long ttl ? ttl : DBNull.Value;
        p[10].Value = (object?)message.UserPropertiesJson ?? DBNull.Value;
        p[11].Value = message.EnqueuedAt.UtcTicks;
        p[12].Value = message.ExpiresAt is DateTimeOffset expiresAt ? expiresAt.UtcTicks : DBNull.Value;
        p[13].Value = message.ScheduledFor is DateTimeOffset scheduledFor ? scheduledFor.UtcTicks : DBNull.Value;
        p[14].Value = (int)message.State;
        p[15].Value = message.DeliveryCount;
        p[16].Value = (object?)message.LockToken ?? DBNull.Value;
        p[17].Value = message.LockedUntil is DateTimeOffset lockedUntil ? lockedUntil.UtcTicks : DBNull.Value;
        p[18].Value = (object?)message.DeadLetterReason ?? DBNull.Value;
        p[19].Value = (object?)message.DeadLetterDescription ?? DBNull.Value;
        command.ExecuteNonQuery();
    }

    private static string? ReadNullableString(SqliteDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static DateTimeOffset ReadTime(long utcTicks) => new(utcTicks, TimeSpan.Zero);

    private static DateTimeOffset? ReadNullableTime(SqliteDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : ReadTime(reader.GetInt64(ordinal));
}
