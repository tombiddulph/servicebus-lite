using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ConfigurationReloadRemovalTests
{
    private static readonly BrokerConfiguration Empty = new("local", [], [], null);

    [Theory]
    [InlineData("a-source", "z-target")]
    [InlineData("z-source", "a-target")]
    public void Removes_empty_routes_as_a_group_in_either_name_order(string source, string target)
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(
            ConfigJsonParser.Parse(
                $$$"""
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[
                    {"Name":"{{{source}}}","Properties":{"ForwardTo":"{{{target}}}"}},
                    {"Name":"{{{target}}}","Properties":{"ForwardTo":"a-topic"}},
                    {"Name":"sink"}
                  ],
                  "Topics":[
                    {"Name":"a-topic","Subscriptions":[{"Name":"sub","Properties":{"ForwardTo":"sink"}}]},
                    {"Name":"z-topic","Subscriptions":[{"Name":"sub","Properties":{"ForwardTo":"a-topic"}}]}
                  ]
                }]}}
                """
            ),
            Assert.Fail
        );

        var result = store.ApplyConfiguration(Empty);
        Assert.True(result.Applied);
        Assert.Empty(result.Warnings);
        Assert.Equal(5, result.Removed.Count);
        Assert.Empty(store.GetAll());
        Assert.Empty(store.GetTopics());
    }

    [Fact]
    public void Late_active_link_retains_its_entire_forwarding_chain_until_retry()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[{"Name":"source","Properties":{"ForwardTo":"events"}},{"Name":"sink"}],
                  "Topics":[{"Name":"events","Subscriptions":[{"Name":"sub","Properties":{"ForwardTo":"sink"}}]}]
                }]}}
                """
            ),
            Assert.Fail
        );
        int checks = 0;
        store.ReadRuntimeState = path => new(0, 0, 0, path == "source" && ++checks > 1);
        var result = store.ApplyConfiguration(Empty);
        Assert.True(result.Applied);
        Assert.Empty(result.Removed);
        Assert.Contains("queue source", result.Retained);
        Assert.Contains("topic events", result.Retained);
        Assert.Contains("queue sink", result.Retained);
        Assert.Equal(3, result.Warnings.Count);
        store.ReadRuntimeState = null;
        Assert.Equal(3, store.ApplyConfiguration(Empty).Removed.Count);
    }

    [Fact]
    public void Failed_publication_restores_live_bindings_and_retry_moves_backlog_once()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[{"Name":"source"},{"Name":"dest"},{"Name":"old"}]
                }]}}
                """
            ),
            Assert.Fail
        );
        using var queues = new NativeQueues(store, TimeProvider.System);
        Assert.True(queues.Registry.TryGet("source", out var source));
        Assert.True(queues.Registry.TryGet("dest", out var dest));
        Assert.True(queues.Registry.TryGet("old", out var old));
        source.Queue.Enqueue(new Message { Payload = [1], MessageId = "before" });
        var history = queues.Registry.History!;
        var before = history.Snapshot().Events.Count;
        var updated = ConfigJsonParser.Parse(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"source","Properties":{"ForwardTo":"dest"}},{"Name":"dest"},{"Name":"new"}]
            }]}}
            """
        );
        var read = store.ReadRuntimeState!;
        int changes = 0;
        queues.Registry.Changed += _ => changes++;
        store.ReadRuntimeState = name =>
            dest.Queue.Count == 1
                ? throw new InvalidOperationException("failure after drain")
                : read(name);
        Assert.Throws<InvalidOperationException>(() => store.ApplyConfiguration(updated));
        Assert.Equal(0, changes);
        Assert.Equal(before, history.Snapshot().Events.Count);
        Assert.True(queues.Registry.IsCurrent(source));
        Assert.True(queues.Registry.IsCurrent(dest));
        Assert.True(queues.Registry.IsCurrent(old));
        Assert.False(queues.Registry.TryGet("new", out _));
        Assert.Null(source.Queue.Options.ForwardTo);
        Assert.Equal("before", Assert.Single(source.Queue.Peek(2)).MessageId);
        Assert.Empty(dest.Queue.Peek(2));
        store.ReadRuntimeState = read;
        Assert.True(store.ApplyConfiguration(updated).Applied);
        Assert.True(history.Snapshot().Events.Count > before);
        Assert.False(queues.Registry.IsCurrent(old));
        Assert.Empty(source.Queue.Peek(2));
        Assert.Equal("before", Assert.Single(dest.Queue.Peek(2)).MessageId);
    }

    [Fact]
    public void Synchronous_change_handler_can_read_committed_topology_on_another_thread()
    {
        using var store = new QueueMetadataStore();
        using var queues = new NativeQueues(store, TimeProvider.System);
        using var observed = new ManualResetEventSlim();
        queues.Registry.Changed += change =>
        {
            if (change.Current is not { } binding)
            {
                return;
            }

            _ = Task.Run(() =>
            {
                if (
                    store.Get("new") is not null
                    && queues.Registry.IsCurrent(binding)
                    && binding.Queue.Count == 0
                )
                {
                    observed.Set();
                }
            });
            Assert.True(observed.Wait(TimeSpan.FromSeconds(5)));
        };
        Assert.True(
            store
                .ApplyConfiguration(
                    ConfigJsonParser.Parse(
                        """
                        {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"new"}]}]}}
                        """
                    )
                )
                .Applied
        );
        Assert.True(observed.IsSet);
    }

    [Fact]
    public void Failed_idle_policy_change_keeps_the_previous_timer_armed()
    {
        var clock = new IdleClock();
        using var store = new QueueMetadataStore { Clock = clock };
        store.SeedQueues(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"idle","Properties":{"AutoDeleteOnIdle":"PT5M"}},{"Name":"old"}
                ]}]}}
                """
            ),
            Assert.Fail
        );
        using var queues = new NativeQueues(store, clock);
        queues.StartAutoDelete();
        Assert.Equal(TimeSpan.FromMinutes(5), clock.Delay);
        int checks = 0;
        store.ReadRuntimeState = _ =>
            ++checks == 2
                ? throw new InvalidOperationException("failure after metadata write")
                : default;
        var update = ConfigJsonParser.Parse(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"idle"}]}]}}
            """
        );
        Assert.Throws<InvalidOperationException>(() => store.ApplyConfiguration(update));
        Assert.Equal(TimeSpan.FromMinutes(5), clock.Delay);
        Assert.True(store.ApplyConfiguration(update).Applied);
        Assert.Equal(Timeout.InfiniteTimeSpan, clock.Delay);
    }

    private sealed class IdleClock : TimeProvider, ITimer
    {
        private readonly DateTimeOffset _now = DateTimeOffset.UtcNow;

        public override DateTimeOffset GetUtcNow() => _now;

        public TimeSpan Delay { get; private set; }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) => this;

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            Delay = dueTime;
            return true;
        }

        public void Dispose() { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task Reload_handles_sync_storage_fault_and_preserves_async_cancellation()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reload-sync-");
        try
        {
            var database = Path.Combine(directory.FullName, "broker.db");
            var path = Path.Combine(directory.FullName, "Config.json");
            using var store = new QueueMetadataStore(database);
            using var db = new SqliteConnection(
                new SqliteConnectionStringBuilder
                {
                    DataSource = database,
                    Pooling = false,
                }.ToString()
            );
            db.Open();
            using var command = db.CreateCommand();
            command.CommandText = """
                CREATE TRIGGER fail BEFORE INSERT ON queue_metadata WHEN NEW.normalized_name = 'B'
                BEGIN SELECT RAISE(ABORT, 'injected'); END;
                """;
            command.ExecuteNonQuery();
            await File.WriteAllTextAsync(
                path,
                """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"a"},{"Name":"b"}]}]}}
                """
            );
            var failure = ConfigurationReloader.ReloadFile(path, store);
            Assert.False(failure.Applied);
            Assert.Contains("SQLite", Assert.Single(failure.Warnings));
            Assert.Empty(store.GetAll());
            command.CommandText = "DROP TRIGGER fail;";
            command.ExecuteNonQuery();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                ConfigurationReloader.ReloadFileAsync(
                    path,
                    store,
                    cancellationToken: new CancellationToken(true)
                )
            );
            Assert.Empty(store.GetAll());
            Assert.True(ConfigurationReloader.ReloadFile(path, store).Applied);
            Assert.Equal(2, store.GetAll().Count);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
