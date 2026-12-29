#:project ../../src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
#:property PublishAot=false
#:property Nullable=enable

using System.Diagnostics;
using System.Reflection;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;

const int Operations = 300;
const int Rounds = 5;
const BindingFlags Instance = BindingFlags.Instance | BindingFlags.NonPublic;
var description = new QueueMetadata(
    "orders",
    """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle></QueueDescription>"""
);
var directory = Directory.CreateDirectory($"sqlite-activity-{Guid.NewGuid():N}");
try
{
    Console.WriteLine(
        $"Runtime {Environment.Version}, processors {Environment.ProcessorCount}, {Operations} operations/round"
    );
    for (var round = 0; round <= Rounds; round++)
    {
        var first = round % 2 == 0 ? SqliteSynchronousMode.Normal : SqliteSynchronousMode.Full;
        foreach (
            var mode in new[]
            {
                first,
                first == SqliteSynchronousMode.Normal
                    ? SqliteSynchronousMode.Full
                    : SqliteSynchronousMode.Normal,
            }
        )
        {
            var clock = new StepClock();
            var path = Path.Combine(directory.FullName, $"{round}-{mode}.db");
            using var metadata = new QueueMetadataStore(path, sqliteSynchronous: mode);
            // Access the normal queue lifecycle without starting listeners or idle timers.
            // Reflection is confined to setup; both PRAGMAs must use the actual broker connections.
            var type = typeof(QueueMetadataStore).Assembly.GetType(
                "ServiceBusLite.Native.NativeQueues",
                true
            )!;
            using var queues = (IDisposable)
                type.GetConstructors(Instance).Single().Invoke([metadata, clock, false]);
            if (!metadata.TryAdd(description))
            {
                throw new InvalidOperationException("Queue creation failed.");
            }
            var roots =
                (IEnumerable<MessageQueue>)
                    type.GetMethod("GetLiveRootQueues", Instance)!.Invoke(queues, null)!;
            var queue = roots.Single();
            var admin = Connection(metadata);
            var messages = Connection(type.GetProperty("Storage", Instance)!.GetValue(queues)!);
            Console.WriteLine(
                $"round={round} requested={mode} SQLite={Scalar(admin, "SELECT sqlite_version()")} "
                    + $"metadata={Settings(admin)} messages={Settings(messages)}"
            );
            Measure("update", true, () =>
            {
                if (!metadata.TryUpdate(description))
                {
                    throw new InvalidOperationException("Queue update failed.");
                }
            });
            Measure("peek", true, () => queue.Peek(1));
            Measure("repeat", false, () => queue.Peek(1));
            Measure("enqueue", true, () => queue.Enqueue(new Message()));

            void Measure(string name, bool advance, Action action)
            {
                var beforeAdmin = Changes(admin);
                var beforeMessages = Changes(messages);
                var start = Stopwatch.GetTimestamp();
                for (var i = 0; i < Operations; i++)
                {
                    if (advance)
                    {
                        clock.Tick();
                    }
                    action();
                }
                var elapsed = Stopwatch.GetElapsedTime(start);
                Console.WriteLine(
                    FormattableString.Invariant(
                        $"{name} ms={elapsed.TotalMilliseconds:F3} metadataRows={Changes(admin) - beforeAdmin} messageStoreRows={Changes(messages) - beforeMessages}"
                    )
                );
            }
        }
    }
}
finally
{
    directory.Delete(recursive: true);
}

static SqliteConnection Connection(object store) =>
    (SqliteConnection)store.GetType().GetField("_connection", Instance)!.GetValue(store)!;

static string Settings(SqliteConnection connection) =>
    $"{Scalar(connection, "PRAGMA journal_mode")}/{Scalar(connection, "PRAGMA synchronous")}";

static long Changes(SqliteConnection connection) =>
    (long)Scalar(connection, "SELECT total_changes()");

static object Scalar(SqliteConnection connection, string sql)
{
    using var command = connection.CreateCommand();
    command.CommandText = sql;
    return command.ExecuteScalar()!;
}

internal sealed class StepClock : TimeProvider
{
    private DateTimeOffset _now = DateTimeOffset.UnixEpoch;

    public override DateTimeOffset GetUtcNow() => _now;

    internal void Tick() => _now = _now.AddMilliseconds(1);
}
