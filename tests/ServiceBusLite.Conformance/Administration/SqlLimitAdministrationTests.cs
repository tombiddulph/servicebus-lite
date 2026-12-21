using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using Xunit;
using AdminSqlRuleFilter = Azure.Messaging.ServiceBus.Administration.SqlRuleFilter;

namespace ServiceBusLite.Conformance.Administration;

public sealed class SqlLimitAdministrationTests
{
    [Fact]
    public async Task Http_rule_create_and_update_use_store_sql_limits_without_replacing_existing_rule()
    {
        using var store = new QueueMetadataStore(sqlOptions: new SqlOptions { MaxExpressions = 2 });
        using var host = new AmqpHost(GetFreeLoopbackPort(), store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var admin = CreateAdminClient(http.Port);
        var topic = $"sql-limits-{Guid.NewGuid():N}";
        const string subscription = "workers";

        await admin.CreateTopicAsync(new CreateTopicOptions(topic), timeout.Token);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, subscription), timeout.Token);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            admin.CreateRuleAsync(topic, subscription, new CreateRuleOptions(
                "too-many-expressions", new AdminSqlRuleFilter("a = 1 AND b = 2")), timeout.Token));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            admin.CreateRuleAsync(topic, subscription, new CreateRuleOptions(
                "too-many-action-assignments", new AdminSqlRuleFilter("a = 1"))
            {
                Action = new SqlRuleAction("SET x = 1, y = 2, z = 3")
            }, timeout.Token));

        await admin.CreateRuleAsync(topic, subscription, new CreateRuleOptions(
            "limited", new AdminSqlRuleFilter("a = 1"))
        {
            Action = new SqlRuleAction("SET x = 1")
        }, timeout.Token);
        var existing = (await admin.GetRuleAsync(topic, subscription, "limited", timeout.Token)).Value;
        existing.Filter = new AdminSqlRuleFilter("a = 1 AND b = 2");
        await Assert.ThrowsAsync<ArgumentException>(() =>
            admin.UpdateRuleAsync(topic, subscription, existing, timeout.Token));
        Assert.Equal("a = 1", Assert.IsType<AdminSqlRuleFilter>(
            (await admin.GetRuleAsync(topic, subscription, "limited", timeout.Token)).Value.Filter).SqlExpression);
    }

    [Fact]
    public async Task Stricter_reopen_rejects_persisted_sql_without_deleting_metadata()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        var databasePath = Path.Combine(directory, "queues.db");
        const string topic = "persisted-sql";
        const string subscription = "workers";

        try
        {
            using (var store = new QueueMetadataStore(databasePath))
            {
                await using var http = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(http.Port);
                await admin.CreateTopicAsync(new CreateTopicOptions(topic));
                await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, subscription));
                await admin.CreateRuleAsync(topic, subscription,
                    new CreateRuleOptions("long-rule", new AdminSqlRuleFilter("a = 1 AND b = 2")));
            }

            Assert.Throws<ConfigurationParseException>(() =>
                new QueueMetadataStore(databasePath, new SqlOptions { MaxExpressions = 2 }));

            using var reopened = new QueueMetadataStore(databasePath);
            await using var restartedHttp = await QueueAdministrationServer.StartAsync(reopened);
            var restartedAdmin = CreateAdminClient(restartedHttp.Port);
            Assert.Equal("a = 1 AND b = 2",
                Assert.IsType<AdminSqlRuleFilter>(
                    (await restartedAdmin.GetRuleAsync(topic, subscription, "long-rule")).Value.Filter).SqlExpression);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static ServiceBusAdministrationClient CreateAdminClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
