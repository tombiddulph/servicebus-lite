using Microsoft.Data.Sqlite;

namespace ServiceBusLite.Administration;

public sealed record QueueMetadata(string Name, string DescriptionXml);

public sealed class QueueMetadataStore : IDisposable
{
    private readonly object _gate = new();
    private readonly SqliteConnection _connection;

    internal event Action<string>? Added;
    internal event Action<string>? Removed;

    public QueueMetadataStore(string? databasePath = null)
    {
        if (databasePath is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        }

        _connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath ?? ":memory:",
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = false
        }.ToString());
        try
        {
            _connection.Open();
            using var command = _connection.CreateCommand();
            if (databasePath is not null)
            {
                command.CommandText = "PRAGMA journal_mode=WAL;";
                command.ExecuteNonQuery();
            }

            command.CommandText = """
                CREATE TABLE IF NOT EXISTS queue_metadata (
                    normalized_name TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    description_xml TEXT NOT NULL
                ) WITHOUT ROWID;
                """;
            command.ExecuteNonQuery();
        }
        catch
        {
            _connection.Dispose();
            throw;
        }
    }

    public bool TryAdd(QueueMetadata queue)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                INSERT INTO queue_metadata (normalized_name, name, description_xml)
                VALUES ($key, $name, $description) ON CONFLICT(normalized_name) DO NOTHING;
                """;
            AddParameters(command, queue);
            if (command.ExecuteNonQuery() == 0)
                return false;
            Added?.Invoke(queue.Name);
            return true;
        }
    }

    public QueueMetadata? Get(string name)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT name, description_xml FROM queue_metadata WHERE normalized_name = $key;
                """;
            command.Parameters.AddWithValue("$key", Normalize(name));
            using var reader = command.ExecuteReader();
            return reader.Read() ? new QueueMetadata(reader.GetString(0), reader.GetString(1)) : null;
        }
    }

    public IReadOnlyList<QueueMetadata> GetAll()
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = "SELECT name, description_xml FROM queue_metadata;";
            using var reader = command.ExecuteReader();
            var queues = new List<QueueMetadata>();
            while (reader.Read())
            {
                queues.Add(new QueueMetadata(reader.GetString(0), reader.GetString(1)));
            }

            return queues.OrderBy(queue => queue.Name, StringComparer.OrdinalIgnoreCase).ToArray();
        }
    }

    public bool TryUpdate(QueueMetadata queue)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = """
                UPDATE queue_metadata SET name = $name, description_xml = $description
                WHERE normalized_name = $key;
                """;
            AddParameters(command, queue);
            return command.ExecuteNonQuery() == 1;
        }
    }

    public bool TryRemove(string name)
    {
        lock (_gate)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = "DELETE FROM queue_metadata WHERE normalized_name = $key;";
            command.Parameters.AddWithValue("$key", Normalize(name));
            if (command.ExecuteNonQuery() == 0)
                return false;
            Removed?.Invoke(name);
            return true;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _connection.Dispose();
        }
    }

    private static string Normalize(string name) => name.ToUpperInvariant();

    private static void AddParameters(SqliteCommand command, QueueMetadata queue)
    {
        command.Parameters.AddWithValue("$key", Normalize(queue.Name));
        command.Parameters.AddWithValue("$name", queue.Name);
        command.Parameters.AddWithValue("$description", queue.DescriptionXml);
    }
}
