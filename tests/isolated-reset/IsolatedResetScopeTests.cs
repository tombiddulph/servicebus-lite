using System.Globalization;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit;
using AdminSqlRuleFilter = Azure.Messaging.ServiceBus.Administration.SqlRuleFilter;

namespace ServiceBusLite.IsolatedReset;

public sealed class IsolatedResetScopeTests
{
    [Fact]
    public async Task Reset_clears_duplicate_history_and_reapplies_the_configured_window()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            ConfigJson = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"orders","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                ]}]}}
                """
        }, ct);

        async Task<string> VerifyGenerationAsync(string body)
        {
            using var lease = fixture.AcquireLease(ct);
            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var sender = client.CreateSender("orders");
            await using var receiver = client.CreateReceiver("orders");
            await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = "reused" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "reused" }, ct);
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(message);
            Assert.Equal(body, message.Body.ToString());
            await receiver.CompleteMessageAsync(message, ct);
            Assert.Empty(await receiver.PeekMessagesAsync(1, cancellationToken: ct));
            return lease.GenerationId;
        }

        var old = await VerifyGenerationAsync("first");
        var replacement = await fixture.ResetAsync(old, ct);
        Assert.NotEqual(old, replacement.GenerationId);
        Assert.Equal(replacement.GenerationId, await VerifyGenerationAsync("second"));
    }

    [Fact]
    public async Task Reset_discards_topology_messages_schedules_dlq_deferred_locks_receivers_rules_and_history()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            ConfigJson = TestSupport.ScenarioConfig
        }, ct);

        string gen1;
        int oldAmqpPort;
        int oldAdminPort;
        string oldDatabase;
        string oldDirectory;
        var due = DateTimeOffset.UtcNow.AddMilliseconds(900);
        using (var lease = fixture.AcquireLease(ct))
        {
            gen1 = lease.GenerationId;
            oldAmqpPort = lease.AmqpPort;
            oldAdminPort = lease.AdminPort;
            oldDatabase = lease.DatabasePath;
            oldDirectory = lease.GenerationDirectory;
            var admin = TestSupport.CreateAdminClient(lease.AdminPort);
            await admin.CreateQueueAsync("ephemeral", ct);
            await admin.CreateTopicAsync(new CreateTopicOptions("admin-topic"), ct);
            await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("admin-topic", "workers"), ct);
            await admin.DeleteRuleAsync("admin-topic", "workers", RuleProperties.DefaultRuleName, ct);
            await admin.CreateRuleAsync("admin-topic", "workers",
                new CreateRuleOptions("only", new AdminSqlRuleFilter("region = 'west'")), ct);

            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var sender = client.CreateSender("orders");
            await using var events = client.CreateSender("events");
            await using var receiver = client.CreateReceiver("orders");

            await sender.SendMessageAsync(new ServiceBusMessage("active"), ct);
            await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled-old"), due, ct);
            await events.SendMessageAsync(new ServiceBusMessage("routed") { ApplicationProperties = { ["region"] = "west" } }, ct);

            await sender.SendMessageAsync(new ServiceBusMessage("dead"), ct);
            var dead = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(dead);
            await receiver.DeadLetterMessageAsync(dead, "poison", "test", ct);

            await sender.SendMessageAsync(new ServiceBusMessage("deferred"), ct);
            var toDefer = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(toDefer);
            await receiver.DeferMessageAsync(toDefer, cancellationToken: ct);

            await sender.SendMessageAsync(new ServiceBusMessage("locked"), ct);
            var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(locked);
            // Leave the delivery locked in generation 1 by closing the receiver without settlement.
        }

        Assert.True(await TestSupport.ScalarAsync(oldDatabase, "SELECT COUNT(*) FROM queue_messages;", ct) > 0);
        await TestSupport.SendAsync(oldAmqpPort, "orders", "tail", ct);

        var gen2 = await fixture.ResetAsync(gen1, ct);
        Assert.NotEqual(gen1, gen2.GenerationId);
        Assert.NotEqual(oldAmqpPort, gen2.AmqpPort);
        Assert.NotEqual(oldAdminPort, gen2.AdminPort);
        Assert.NotEqual(oldDatabase, gen2.DatabasePath);
        Assert.NotEqual(oldDirectory, gen2.GenerationDirectory);
        Assert.False(Directory.Exists(oldDirectory));
        Assert.False(File.Exists(oldDatabase));
        await TestSupport.WaitForHttpFailureAsync(oldAdminPort, ct);
        Assert.True(await TestSupport.AdminHealthFailsAsync(oldAdminPort, ct));

        // Wait past the old scheduled activation deadline; no timer from generation 1 may fire.
        await Task.Delay(1000, ct);

        using (var lease = fixture.AcquireLease(ct))
        {
            var admin = TestSupport.CreateAdminClient(lease.AdminPort);
            Assert.False((await admin.QueueExistsAsync("ephemeral", ct)).Value);
            Assert.True((await admin.QueueExistsAsync("orders", ct)).Value);
            Assert.False((await admin.TopicExistsAsync("admin-topic", ct)).Value);
            Assert.True((await admin.TopicExistsAsync("events", ct)).Value);
            Assert.True((await admin.SubscriptionExistsAsync("events", "all", ct)).Value);
            var rules = new List<RuleProperties>();
            await foreach (var rule in admin.GetRulesAsync("events", "west", ct))
            {
                rules.Add(rule);
            }

            var western = Assert.Single(rules, rule => rule.Name == "western");
            Assert.IsType<AdminSqlRuleFilter>(western.Filter);

            Assert.Equal(0L, await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT COUNT(*) FROM queue_messages;", ct));
            Assert.Equal(0L, await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT COUNT(*) FROM queue_sequences;", ct));

            Assert.Null(await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
            Assert.Null(await TestSupport.PeekBodyAsync(lease.AmqpPort, "events", ct, "all"));
            Assert.Null(await TestSupport.PeekBodyAsync(lease.AmqpPort, "events", ct, "west"));

            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var sender = client.CreateSender("orders");
            await using var receiver = client.CreateReceiver("orders");
            await using var dlq = client.CreateReceiver("orders",
                new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            await sender.SendMessageAsync(new ServiceBusMessage("post-reset"), ct);
            var fresh = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(fresh);
            Assert.Equal("post-reset", fresh.Body.ToString());
            Assert.Equal(1, fresh.SequenceNumber);
            await receiver.CompleteMessageAsync(fresh, ct);
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), ct));
            Assert.Null(await dlq.PeekMessageAsync(cancellationToken: ct));
        }
    }

    [Fact]
    public async Task Reset_with_sqlite_store_opens_fresh_durable_database_and_resets_sequences()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        await using var fixture = await IsolatedResetFixture.StartAsync(
            new IsolatedResetOptions { EnableReset = true }, ct);

        string oldDatabase;
        using (var lease = fixture.AcquireLease(ct))
        {
            oldDatabase = lease.DatabasePath;
            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var sender = client.CreateSender("orders");
            await sender.SendMessagesAsync([
                new ServiceBusMessage("one"),
                new ServiceBusMessage("two"),
                new ServiceBusMessage("three")
            ], ct);
            Assert.Equal(3L, await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT COUNT(*) FROM queue_messages WHERE queue_name = 'ORDERS';", ct));
            Assert.True(await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT last_value FROM queue_sequences WHERE queue_name = 'ORDERS';", ct) >= 3);
        }

        var fresh = await fixture.ResetAsync(ct);
        Assert.NotEqual(oldDatabase, fresh.DatabasePath);
        Assert.True(File.Exists(fresh.DatabasePath));

        Assert.Equal(0L, await TestSupport.ScalarAsync(fresh.DatabasePath,
            "SELECT COUNT(*) FROM queue_messages;", ct));
        Assert.Equal(0L, await TestSupport.ScalarAsync(fresh.DatabasePath,
            "SELECT COUNT(*) FROM queue_sequences;", ct));
        Assert.Equal("wal", await ScalarTextAsync(fresh.DatabasePath, "PRAGMA journal_mode;", ct));

        using (var lease = fixture.AcquireLease(ct))
        {
            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var sender = client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("durable-after-reset"), ct);
            Assert.Equal(1L, await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT last_value FROM queue_sequences WHERE queue_name = 'ORDERS';", ct));
            Assert.Equal(1L, await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT COUNT(*) FROM queue_messages WHERE queue_name = 'ORDERS';", ct));
        }

        // Restart the broker process on the same post-reset SQLite file. Only the durable
        // post-reset row may recover; pre-reset rows, locks, schedules and sequences must not.
        var restarted = await fixture.RestartCurrentBrokerForTestAsync(ct);
        Assert.Equal(fresh.GenerationId, restarted.GenerationId);
        Assert.Equal(fresh.DatabasePath, restarted.DatabasePath);
        Assert.NotEqual(fresh.AmqpPort, restarted.AmqpPort);
        Assert.NotEqual(fresh.AdminPort, restarted.AdminPort);
        Assert.Equal(1L, await TestSupport.ScalarAsync(restarted.DatabasePath,
            "SELECT COUNT(*) FROM queue_messages WHERE queue_name = 'ORDERS';", ct));
        Assert.Equal(1L, await TestSupport.ScalarAsync(restarted.DatabasePath,
            "SELECT last_value FROM queue_sequences WHERE queue_name = 'ORDERS';", ct));
        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(restarted.GenerationId, lease.GenerationId);
            lease.EnsureCurrent();
            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var receiver = client.CreateReceiver("orders");
            var recovered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(recovered);
            Assert.Equal("durable-after-reset", recovered.Body.ToString());
            Assert.Equal(1, recovered.SequenceNumber);
            await receiver.CompleteMessageAsync(recovered, ct);
            await using var sender = client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("after-restart"), ct);
            Assert.Equal(2L, await TestSupport.ScalarAsync(lease.DatabasePath,
                "SELECT last_value FROM queue_sequences WHERE queue_name = 'ORDERS';", ct));
        }
    }

    [Fact]
    public async Task Reset_is_scoped_to_one_fixture_and_other_namespaces_are_untouched()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var alpha = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            ConfigJson = TestSupport.NamespaceConfig("alpha")
        }, ct);
        await using var beta = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            ConfigJson = TestSupport.NamespaceConfig("beta")
        }, ct);

        string alphaGen1;
        string betaGen1;
        int betaAmqp;
        using (var lease = alpha.AcquireLease(ct))
        {
            alphaGen1 = lease.GenerationId;
            await TestSupport.SendAsync(lease.AmqpPort, "orders", "alpha-old", ct);
            await TestSupport.SendAsync(lease.AmqpPort, "events", "alpha-event", ct);
        }
        using (var lease = beta.AcquireLease(ct))
        {
            betaGen1 = lease.GenerationId;
            betaAmqp = lease.AmqpPort;
            await TestSupport.SendAsync(lease.AmqpPort, "orders", "beta-keep", ct);
        }

        var alphaGen2 = await alpha.ResetAsync(alphaGen1, ct);
        Assert.NotEqual(alphaGen1, alphaGen2.GenerationId);
        Assert.NotEqual(alpha.RootDirectory, beta.RootDirectory);

        using (var alphaLease = alpha.AcquireLease(ct))
        {
            Assert.Equal(alphaGen2.GenerationId, alphaLease.GenerationId);
            Assert.Null(await TestSupport.PeekBodyAsync(alphaLease.AmqpPort, "orders", ct));
            Assert.Null(await TestSupport.PeekBodyAsync(alphaLease.AmqpPort, "events", ct, "all"));
        }

        using (var betaLease = beta.AcquireLease(ct))
        {
            Assert.Equal(betaGen1, betaLease.GenerationId);
            Assert.Equal(betaAmqp, betaLease.AmqpPort);
            betaLease.EnsureCurrent();
            Assert.Equal("beta-keep", await TestSupport.PeekBodyAsync(betaLease.AmqpPort, "orders", ct));
        }
    }

    private static async Task<string> ScalarTextAsync(string databasePath, string sql, CancellationToken ct)
    {
        await using var connection = new Microsoft.Data.Sqlite.SqliteConnection(
            new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Mode = Microsoft.Data.Sqlite.SqliteOpenMode.ReadWrite,
                Pooling = false,
                DefaultTimeout = 5
            }.ToString());
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? "";
    }
}
