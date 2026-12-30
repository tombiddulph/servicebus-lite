using System.Diagnostics;
using System.Reflection;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AutoDeleteOnIdleConformanceTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan FiveMinutes = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Auto_delete_on_idle_round_trips_for_queues_topics_and_subscriptions()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;

        var defaultQueue = (await admin.CreateQueueAsync("default-q")).Value;
        Assert.Equal(TimeSpan.MaxValue, defaultQueue.AutoDeleteOnIdle);

        var createdQueue = (await admin.CreateQueueAsync(new CreateQueueOptions("idle-q")
        {
            AutoDeleteOnIdle = TimeSpan.FromMinutes(10)
        })).Value;
        Assert.Equal(TimeSpan.FromMinutes(10), createdQueue.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.FromMinutes(10), (await admin.GetQueueAsync("idle-q")).Value.AutoDeleteOnIdle);

        createdQueue.AutoDeleteOnIdle = TimeSpan.FromMinutes(20);
        Assert.Equal(TimeSpan.FromMinutes(20), (await admin.UpdateQueueAsync(createdQueue)).Value.AutoDeleteOnIdle);

        var defaultTopic = (await admin.CreateTopicAsync("default-t")).Value;
        Assert.Equal(TimeSpan.MaxValue, defaultTopic.AutoDeleteOnIdle);

        var createdTopic = (await admin.CreateTopicAsync(new CreateTopicOptions("idle-t")
        {
            AutoDeleteOnIdle = TimeSpan.FromMinutes(12)
        })).Value;
        Assert.Equal(TimeSpan.FromMinutes(12), createdTopic.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.FromMinutes(12), (await admin.GetTopicAsync("idle-t")).Value.AutoDeleteOnIdle);

        var defaultSub = (await admin.CreateSubscriptionAsync("idle-t", "default-s")).Value;
        Assert.Equal(TimeSpan.MaxValue, defaultSub.AutoDeleteOnIdle);

        var createdSub = (await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("idle-t", "idle-s")
        {
            AutoDeleteOnIdle = TimeSpan.FromMinutes(8)
        })).Value;
        Assert.Equal(TimeSpan.FromMinutes(8), createdSub.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.FromMinutes(8), (await admin.GetSubscriptionAsync("idle-t", "idle-s")).Value.AutoDeleteOnIdle);

        createdSub.AutoDeleteOnIdle = TimeSpan.FromMinutes(15);
        Assert.Equal(TimeSpan.FromMinutes(15), (await admin.UpdateSubscriptionAsync(createdSub)).Value.AutoDeleteOnIdle);
    }

    [Fact]
    public async Task Rejects_auto_delete_on_idle_shorter_than_five_minutes_with_bad_request()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;
        await admin.CreateTopicAsync("ok-t");

        var port = new Uri(host.AdministrationConnectionString
            .Split(';')[0]
            .Replace("Endpoint=sb://", "http://", StringComparison.Ordinal)).Port;
        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}/") };

        async Task AssertBadRequestAsync(string path, string descriptionName, string duration)
        {
            var xml = $"""
                <entry xmlns="http://www.w3.org/2005/Atom">
                  <content type="application/xml">
                    <{descriptionName} xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                      <AutoDeleteOnIdle>{duration}</AutoDeleteOnIdle>
                    </{descriptionName}>
                  </content>
                </entry>
                """;
            using var response = await http.PutAsync(path, new StringContent(xml, System.Text.Encoding.UTF8, "application/atom+xml"));
            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
        }

        await AssertBadRequestAsync("bad-q", "QueueDescription", "PT4M59S");
        await AssertBadRequestAsync("bad-q", "QueueDescription", "PT0S");
        await AssertBadRequestAsync("bad-t", "TopicDescription", "PT1M");
        await AssertBadRequestAsync("ok-t/Subscriptions/bad-s", "SubscriptionDescription", "PT30S");
    }

    [Fact]
    public async Task Deletes_idle_queue_and_preserves_disabled_queue()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;

        await admin.CreateQueueAsync(new CreateQueueOptions("idle-q") { AutoDeleteOnIdle = FiveMinutes });
        await admin.CreateQueueAsync(new CreateQueueOptions("forever-q") { AutoDeleteOnIdle = TimeSpan.MaxValue });

        host.AdvanceTime(TimeSpan.FromMinutes(4));
        Assert.Contains(await ListQueuesAsync(admin), q => q == "idle-q");

        host.AdvanceTime(TimeSpan.FromMinutes(1));
        var remaining = await ListQueuesAsync(admin);
        Assert.DoesNotContain("idle-q", remaining);
        Assert.Contains("forever-q", remaining);
    }

    [Fact]
    public async Task Activity_and_admin_get_reset_idle_timer_while_listing_does_not()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;

        await admin.CreateQueueAsync(new CreateQueueOptions("active-q") { AutoDeleteOnIdle = FiveMinutes });

        // Listing does not reset idle timer.
        host.AdvanceTime(TimeSpan.FromMinutes(3));
        Assert.Contains("active-q", await ListQueuesAsync(admin));
        host.AdvanceTime(TimeSpan.FromMinutes(1));

        // Admin GET resets idle timer at t=4m.
        Assert.True((await admin.QueueExistsAsync("active-q")).Value);
        host.AdvanceTime(TimeSpan.FromMinutes(4));
        Assert.Contains("active-q", await ListQueuesAsync(admin));

        // Send, peek, receive, complete reset idle timer.
        await using (var client = host.CreateClient())
        {
            await using (var sender = client.CreateSender("active-q"))
            {
                await sender.SendMessageAsync(new ServiceBusMessage("ping"));
            }

            host.AdvanceTime(TimeSpan.FromMinutes(4));
            Assert.Contains("active-q", await ListQueuesAsync(admin));

            await using (var receiver = client.CreateReceiver("active-q"))
            {
                var peeked = await receiver.PeekMessageAsync();
                Assert.NotNull(peeked);
            }

            host.AdvanceTime(TimeSpan.FromMinutes(4));
            Assert.Contains("active-q", await ListQueuesAsync(admin));

            await using (var receiver = client.CreateReceiver("active-q"))
            {
                var message = await receiver.ReceiveMessageAsync(Wait);
                Assert.NotNull(message);
                await receiver.CompleteMessageAsync(message);
            }
        }

        // Wait deterministically for the broker to finish AMQP link detach/close before advancing time.
        await WaitForNoActiveLinksAsync(host, "active-q", waitForConnectionsClosed: true);

        host.AdvanceTime(TimeSpan.FromMinutes(4));
        Assert.Contains("active-q", await ListQueuesAsync(admin));

        host.AdvanceTime(TimeSpan.FromMinutes(1));
        Assert.DoesNotContain("active-q", await ListQueuesAsync(admin));
    }

    [Fact]
    public async Task Attached_link_blocks_auto_delete_until_detached_then_waits_full_window()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;

        await admin.CreateQueueAsync(new CreateQueueOptions("linked-q") { AutoDeleteOnIdle = FiveMinutes });
        await using var client = host.CreateClient();

        // Force AMQP sender link attach by sending one message and keeping sender open.
        var sender = client.CreateSender("linked-q");
        await sender.SendMessageAsync(new ServiceBusMessage("hold"));
        await WaitForActiveLinkAsync(host, "linked-q");

        host.AdvanceTime(TimeSpan.FromMinutes(30));
        Assert.Contains("linked-q", await ListQueuesAsync(admin));

        // Detach the sender link and wait deterministically for the broker to finalize detach;
        // idle window restarts at detach time.
        await sender.DisposeAsync();
        await WaitForNoActiveLinksAsync(host, "linked-q", waitForConnectionsClosed: false);
        host.AdvanceTime(TimeSpan.FromMinutes(4));
        Assert.Contains("linked-q", await ListQueuesAsync(admin));

        host.AdvanceTime(TimeSpan.FromMinutes(1));
        Assert.DoesNotContain("linked-q", await ListQueuesAsync(admin));
    }

    [Fact]
    public async Task Deletes_idle_topic_and_subscription_with_subscription_activity_keeping_topic_alive()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;

        await admin.CreateTopicAsync(new CreateTopicOptions("idle-t") { AutoDeleteOnIdle = FiveMinutes });
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("idle-t", "short-s")
        {
            AutoDeleteOnIdle = FiveMinutes
        });
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("idle-t", "long-s")
        {
            AutoDeleteOnIdle = TimeSpan.FromMinutes(10)
        });

        host.AdvanceTime(TimeSpan.FromMinutes(3));
        // Activity on long-s keeps both long-s and parent topic alive.
        Assert.True((await admin.SubscriptionExistsAsync("idle-t", "long-s")).Value);

        host.AdvanceTime(TimeSpan.FromMinutes(2)); // t=5m: short-s expires, topic and long-s survive!
        Assert.Contains("idle-t", await ListTopicsAsync(admin));
        var subs = await ListSubscriptionsAsync(admin, "idle-t");
        Assert.DoesNotContain("short-s", subs);
        Assert.Contains("long-s", subs);

        host.AdvanceTime(TimeSpan.FromMinutes(3)); // t=8m: 5m after last activity at t=3m -> topic expires!
        Assert.DoesNotContain("idle-t", await ListTopicsAsync(admin));
    }

    [Fact]
    public async Task Forwarding_reference_prevents_auto_delete_and_cascades_when_source_expires()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;

        // Permanent source keeps target alive indefinitely.
        await admin.CreateQueueAsync(new CreateQueueOptions("perm-target") { AutoDeleteOnIdle = FiveMinutes });
        await admin.CreateQueueAsync(new CreateQueueOptions("perm-source")
        {
            AutoDeleteOnIdle = TimeSpan.MaxValue,
            ForwardTo = "perm-target"
        });

        // Expiring source allows cascade deletion of target once source expires.
        await admin.CreateQueueAsync(new CreateQueueOptions("temp-target") { AutoDeleteOnIdle = FiveMinutes });
        await admin.CreateQueueAsync(new CreateQueueOptions("temp-source")
        {
            AutoDeleteOnIdle = FiveMinutes,
            ForwardTo = "temp-target"
        });

        host.AdvanceTime(TimeSpan.FromMinutes(10));
        var queues = await ListQueuesAsync(admin);
        Assert.Contains("perm-source", queues);
        Assert.Contains("perm-target", queues);
        Assert.DoesNotContain("temp-source", queues);
        Assert.DoesNotContain("temp-target", queues);
    }

    [Fact]
    public async Task Subscription_expires_independently_and_releases_last_dead_letter_reference()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;
        await admin.CreateTopicAsync("permanent");
        await admin.CreateQueueAsync(new CreateQueueOptions("target") { AutoDeleteOnIdle = FiveMinutes });
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("permanent", "temporary")
        {
            AutoDeleteOnIdle = TimeSpan.FromMinutes(10),
            ForwardDeadLetteredMessagesTo = "target"
        });

        host.AdvanceTime(FiveMinutes);
        Assert.Contains("target", await ListQueuesAsync(admin));
        host.AdvanceTime(FiveMinutes);
        Assert.Empty(await ListSubscriptionsAsync(admin, "permanent"));
        Assert.DoesNotContain("target", await ListQueuesAsync(admin));
    }

    [Fact]
    public async Task Topic_get_refreshes_idle_deadline()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;
        await admin.CreateTopicAsync(new CreateTopicOptions("events") { AutoDeleteOnIdle = FiveMinutes });
        host.AdvanceTime(TimeSpan.FromMinutes(4));
        await admin.GetTopicAsync("events");
        host.AdvanceTime(TimeSpan.FromMinutes(4));
        Assert.Contains("events", await ListTopicsAsync(admin));
        host.AdvanceTime(TimeSpan.FromMinutes(1));
        Assert.DoesNotContain("events", await ListTopicsAsync(admin));
    }

    [Fact]
    public async Task Restore_reinstates_forwarding_protection_until_the_last_source_is_removed()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = Start);
        var admin = host.Administration;
        await admin.CreateQueueAsync(new CreateQueueOptions("target") { AutoDeleteOnIdle = FiveMinutes });
        await admin.CreateQueueAsync(new CreateQueueOptions("source") { ForwardTo = "target" });
        await host.SnapshotAsync("linked");
        await admin.DeleteQueueAsync("source");
        await host.RestoreAsync("linked");
        host.AdvanceTime(FiveMinutes);
        Assert.Contains("target", await ListQueuesAsync(admin));
        await admin.DeleteQueueAsync("source");
        host.AdvanceTime(TimeSpan.FromSeconds(1));
        Assert.DoesNotContain("target", await ListQueuesAsync(admin));
    }

    [Fact]
    public async Task Configured_topic_and_subscription_are_exempt_from_auto_delete()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-autodelete-cfg-");
        try
        {
            var configPath = Path.Combine(directory.FullName, "Config.json");
            await File.WriteAllTextAsync(configPath, """
                {
                  "UserConfig": {
                    "Namespaces": [{
                      "Name": "sbemulatorns",
                      "Topics": [{
                        "Name": "cfg-topic",
                        "Properties": { "AutoDeleteOnIdle": "PT5M" },
                        "Subscriptions": [{
                          "Name": "cfg-sub",
                          "Properties": { "AutoDeleteOnIdle": "PT5M" }
                        }]
                      }]
                    }]
                  }
                }
                """);

            await using var host = await ServiceBusLiteHost.StartAsync(o =>
            {
                o.ConfigurationPath = configPath;
                o.InitialTime = Start;
            });

            host.AdvanceTime(TimeSpan.FromHours(1));
            Assert.Contains("cfg-topic", await ListTopicsAsync(host.Administration));
            Assert.Contains("cfg-sub", await ListSubscriptionsAsync(host.Administration, "cfg-topic"));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Auto_delete_and_last_activity_survive_sqlite_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-autodelete-sqlite-");
        var dbPath = Path.Combine(directory.FullName, "broker.db");
        try
        {
            // Phase 1: create queue at T0, advance 3m, send message (activity at T0+3m), dispose.
            await using (var host = await ServiceBusLiteHost.StartAsync(o =>
            {
                o.DatabasePath = dbPath;
                o.InitialTime = Start;
            }))
            {
                await host.Administration.CreateQueueAsync(new CreateQueueOptions("persist-q")
                {
                    AutoDeleteOnIdle = FiveMinutes
                });
                host.AdvanceTime(TimeSpan.FromMinutes(3));
                await using var client = host.CreateClient();
                await using var sender = client.CreateSender("persist-q");
                await sender.SendMessageAsync(new ServiceBusMessage("keep-alive"));
            }

            // Phase 2: restart at T0+6m (only 3m after send at T0+3m) -> queue must still exist!
            await using (var restarted = await ServiceBusLiteHost.StartAsync(o =>
            {
                o.DatabasePath = dbPath;
                o.InitialTime = Start.AddMinutes(6);
            }))
            {
                Assert.Contains("persist-q", await ListQueuesAsync(restarted.Administration));
                restarted.AdvanceTime(TimeSpan.FromMinutes(1)); // T0+7m (4m after send)
                Assert.Contains("persist-q", await ListQueuesAsync(restarted.Administration));
            }

            // Phase 3: restart at T0+8m (5m after send at T0+3m) -> queue is deleted on startup sweep!
            await using (var expired = await ServiceBusLiteHost.StartAsync(o =>
            {
                o.DatabasePath = dbPath;
                o.InitialTime = Start.AddMinutes(8);
            }))
            {
                Assert.DoesNotContain("persist-q", await ListQueuesAsync(expired.Administration));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData(6)]
    [InlineData(9)]
    public async Task Abrupt_exit_recovers_acknowledged_send_until_full_idle_window(
        int restartMinute
    )
    {
        var directory = Directory.CreateTempSubdirectory("sbl-idle-exit-");
        var path = Path.Combine(directory.FullName, "broker.db");
        try
        {
            var workerPath = GetType()
                .Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
                .Single(item => item.Key == "LifecycleWorkerPath")
                .Value!;
            var start = new ProcessStartInfo("dotnet")
            {
                UseShellExecute = false,
                ArgumentList = { Path.GetFullPath(workerPath), "idle", path, Start.ToString("O") },
            };
            using var worker = Process.Start(start)!;
            try
            {
                await worker.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(0, worker.ExitCode);
            }
            finally
            {
                if (!worker.HasExited)
                {
                    worker.Kill(entireProcessTree: true);
                    await worker.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
            }

            await using var host = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.DatabasePath = path;
                options.InitialTime = Start.AddMinutes(restartMinute);
            });
            var names = await ListQueuesAsync(host.Administration);
            if (restartMinute == 9)
            {
                Assert.DoesNotContain("persist-q", names);
                return;
            }
            Assert.Contains("persist-q", names);
            await using var client = host.CreateClient();
            await using var receiver = client.CreateReceiver("persist-q");
            var messages = await receiver.PeekMessagesAsync(2);
            Assert.Equal(
                ["first", "keep-alive"],
                messages.Select(message => message.Body.ToString())
            );
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Legacy_database_without_last_activity_columns_migrates_idempotently()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-autodelete-legacy-");
        var dbPath = Path.Combine(directory.FullName, "legacy.db");
        try
        {
            using (var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = dbPath,
                Pooling = false
            }.ToString()))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText = """
                    CREATE TABLE queue_metadata (
                        normalized_name TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL
                    ) WITHOUT ROWID;
                    INSERT INTO queue_metadata (normalized_name, name, description_xml)
                    VALUES ('LEGACY', 'legacy', '<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>');

                    CREATE TABLE admin_topic_metadata (
                        normalized_name TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL
                    ) WITHOUT ROWID;

                    CREATE TABLE admin_subscription_metadata (
                        topic_key TEXT NOT NULL,
                        normalized_name TEXT NOT NULL,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL,
                        create_default_rule_when_empty INTEGER NOT NULL,
                        ordinal INTEGER NOT NULL,
                        PRIMARY KEY (topic_key, normalized_name)
                    ) WITHOUT ROWID;

                    CREATE TABLE admin_rule_metadata (
                        topic_key TEXT NOT NULL,
                        subscription_key TEXT NOT NULL,
                        normalized_name TEXT NOT NULL,
                        name TEXT NOT NULL,
                        description_xml TEXT NOT NULL,
                        ordinal INTEGER NOT NULL,
                        PRIMARY KEY (topic_key, subscription_key, normalized_name)
                    ) WITHOUT ROWID;
                    """;
                command.ExecuteNonQuery();
            }

            using (var store = new QueueMetadataStore(dbPath))
            {
                Assert.NotNull(store.Get("legacy"));
                Assert.Null(store.GetQueueLastActivity("legacy"));
                store.TouchQueue("legacy");
                Assert.NotNull(store.GetQueueLastActivity("legacy"));
            }

            // Re-opening is idempotent.
            using (var reopened = new QueueMetadataStore(dbPath))
            {
                Assert.NotNull(reopened.Get("legacy"));
                Assert.NotNull(reopened.GetQueueLastActivity("legacy"));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task<List<string>> ListQueuesAsync(ServiceBusAdministrationClient admin)
    {
        var names = new List<string>();
        await foreach (var queue in admin.GetQueuesAsync())
        {
            names.Add(queue.Name);
        }

        return names;
    }

    private static async Task<List<string>> ListTopicsAsync(ServiceBusAdministrationClient admin)
    {
        var names = new List<string>();
        await foreach (var topic in admin.GetTopicsAsync())
        {
            names.Add(topic.Name);
        }

        return names;
    }

    private static async Task<List<string>> ListSubscriptionsAsync(ServiceBusAdministrationClient admin, string topic)
    {
        var names = new List<string>();
        await foreach (var sub in admin.GetSubscriptionsAsync(topic))
        {
            names.Add(sub.SubscriptionName);
        }

        return names;
    }

    private static AmqpHost GetBroker(ServiceBusLiteHost host) =>
        (AmqpHost)typeof(ServiceBusLiteHost)
            .GetField("_broker", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(host)!;

    private static async Task WaitForActiveLinkAsync(ServiceBusLiteHost host, string queueName)
    {
        var broker = GetBroker(host);
        await WaitUntilAsync(
            () => broker.Store.ReadRuntimeState?.Invoke(queueName).HasActiveLinks == true,
            $"active link attach on '{queueName}'"
        );
    }

    private static async Task WaitForNoActiveLinksAsync(
        ServiceBusLiteHost host,
        string queueName,
        bool waitForConnectionsClosed)
    {
        var broker = GetBroker(host);
        await WaitUntilAsync(
            () =>
            {
                if (broker.Store.ReadRuntimeState?.Invoke(queueName).HasActiveLinks == true)
                {
                    return false;
                }

                var amqp = broker.GetAmqpSnapshot();
                if (amqp.Links.Count > 0 || (waitForConnectionsClosed && amqp.Connections.Count > 0))
                {
                    return false;
                }

                var diagnostics = broker.DiagnosticsSource.GetConnections();
                if (diagnostics.Links.Count > 0 || (waitForConnectionsClosed && diagnostics.Connections.Count > 0))
                {
                    return false;
                }

                return !waitForConnectionsClosed || broker.Snapshot().Links.Count == 0;
            },
            $"link detach cleanup on '{queueName}'"
        );
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string description)
    {
        var deadline = Environment.TickCount64 + (long)Wait.TotalMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for {description}.");
            }

            await Task.Delay(10);
        }
    }
}
