using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Testing;
using Xunit;
using AdminSqlRuleFilter = Azure.Messaging.ServiceBus.Administration.SqlRuleFilter;

namespace ServiceBusLite.Conformance;

public sealed class ConfigurationReloadConformanceTests
{
    private const string InitialRuleConfig = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "local",
              "Queues": [{ "Name": "orders" }],
              "Topics": [{
                "Name": "events",
                "Subscriptions": [{
                  "Name": "west",
                  "Rules": [{
                    "Name": "route",
                    "Properties": {
                      "FilterType": "Sql",
                      "SqlFilter": { "SqlExpression": "region = 'west'" },
                      "Action": { "SqlExpression": "SET version = 'v1'" }
                    }
                  }]
                }]
              }]
            }]
          }
        }
        """;

    private const string UpdatedRuleConfig = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "local",
              "Queues": [{ "Name": "orders" }, { "Name": "added-queue" }],
              "Topics": [
                {
                  "Name": "events",
                  "Subscriptions": [{
                    "Name": "west",
                    "Rules": [{
                      "Name": "route",
                      "Properties": {
                        "FilterType": "Sql",
                        "SqlFilter": { "SqlExpression": "region = 'east'" },
                        "Action": { "SqlExpression": "SET version = 'v2'" }
                      }
                    }]
                  }]
                },
                {
                  "Name": "added-topic",
                  "Subscriptions": [{ "Name": "added-sub" }]
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task Hot_reload_adds_entities_updates_rules_and_preserves_queued_messages()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reload-");
        var path = Path.Combine(directory.FullName, "Config.json");
        await File.WriteAllTextAsync(path, InitialRuleConfig);
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(options => options.ConfigurationPath = path);
            await using var client = host.CreateClient();
            await using var sender = client.CreateSender("events");
            await using var west = client.CreateReceiver("events", "west");

            await sender.SendMessageAsync(new ServiceBusMessage("first")
            {
                ApplicationProperties = { ["region"] = "west" }
            });
            var first = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(first);
            Assert.Equal("v1", first.ApplicationProperties["version"]);
            await west.CompleteMessageAsync(first);

            await sender.SendMessageAsync(new ServiceBusMessage("queued-before")
            {
                ApplicationProperties = { ["region"] = "west" }
            });
            Assert.NotNull(await west.PeekMessageAsync());

            await File.WriteAllTextAsync(path, UpdatedRuleConfig);
            ConfigurationReloadResult result = await host.ReloadConfigurationAsync();

            Assert.True(result.Applied);
            Assert.Contains("queue added-queue", result.Added);
            Assert.Contains("topic added-topic", result.Added);
            Assert.Contains("subscription added-topic/added-sub", result.Added);
            Assert.True((await host.Administration.QueueExistsAsync("added-queue")).Value);
            Assert.True((await host.Administration.TopicExistsAsync("added-topic")).Value);
            Assert.True((await host.Administration.SubscriptionExistsAsync("added-topic", "added-sub")).Value);

            var retained = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(retained);
            Assert.Equal("queued-before", retained.Body.ToString());
            Assert.Equal("v1", retained.ApplicationProperties["version"]);
            await west.CompleteMessageAsync(retained);

            await sender.SendMessageAsync(new ServiceBusMessage("west-now")
            {
                ApplicationProperties = { ["region"] = "west" }
            });
            Assert.Null(await west.PeekMessageAsync());
            await sender.SendMessageAsync(new ServiceBusMessage("east-now")
            {
                ApplicationProperties = { ["region"] = "east" }
            });
            var routed = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(routed);
            Assert.Equal("east-now", routed.Body.ToString());
            Assert.Equal("v2", routed.ApplicationProperties["version"]);
            await west.CompleteMessageAsync(routed);

            await using var addedSender = client.CreateSender("added-queue");
            await addedSender.SendMessageAsync(new ServiceBusMessage("added"));
            await using var addedReceiver = client.CreateReceiver("added-queue");
            Assert.Equal("added", (await addedReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());
            await using var addedTopicSender = client.CreateSender("added-topic");
            await addedTopicSender.SendMessageAsync(new ServiceBusMessage("added-topic-message"));
            await using var addedSubReceiver = client.CreateReceiver("added-topic", "added-sub");
            Assert.Equal("added-topic-message",
                (await addedSubReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Hot_reload_invalid_file_logs_a_warning_and_preserves_the_running_topology()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reload-invalid-");
        var path = Path.Combine(directory.FullName, "Config.json");
        await File.WriteAllTextAsync(path, InitialRuleConfig);
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(options => options.ConfigurationPath = path);

            await File.WriteAllTextAsync(path, """{ "UserConfig": """);
            var malformed = await host.ReloadConfigurationAsync();
            Assert.False(malformed.Applied);
            Assert.NotEmpty(malformed.Warnings);
            Assert.Contains(host.ConfigurationWarnings, warning => warning.Contains("reload failed", StringComparison.Ordinal));
            Assert.Contains(host.ConfigurationWarnings, warning => warning.Contains("Invalid JSON", StringComparison.Ordinal));
            Assert.DoesNotContain("UserConfig", string.Join("\n", malformed.Warnings));
            Assert.True((await host.Administration.QueueExistsAsync("orders")).Value);

            await File.WriteAllTextAsync(path, InitialRuleConfig.Replace("region = 'west'", "region = = 'west'", StringComparison.Ordinal));
            var invalidSql = await host.ReloadConfigurationAsync();
            Assert.False(invalidSql.Applied);
            Assert.NotEmpty(invalidSql.Warnings);
            Assert.Contains(host.ConfigurationWarnings, warning => warning.Contains("Invalid SQL", StringComparison.Ordinal));
            Assert.True((await host.Administration.TopicExistsAsync("events")).Value);
            var rule = (await host.Administration.GetRuleAsync("events", "west", "route")).Value;
            Assert.Equal("region = 'west'", Assert.IsType<AdminSqlRuleFilter>(rule.Filter).SqlExpression);
            Assert.Equal("SET version = 'v1'", Assert.IsType<SqlRuleAction>(rule.Action).SqlExpression);

            await using var client = host.CreateClient();
            await using var sender = client.CreateSender("events");
            await using var west = client.CreateReceiver("events", "west");
            await sender.SendMessageAsync(new ServiceBusMessage("still-working")
            {
                ApplicationProperties = { ["region"] = "west" }
            });
            var received = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(received);
            Assert.Equal("v1", received.ApplicationProperties["version"]);
            await west.CompleteMessageAsync(received);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Hot_reload_safe_removal_keeps_nonempty_entities_and_removes_empty_ones()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reload-removal-");
        var path = Path.Combine(directory.FullName, "Config.json");
        const string initial = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Queues": [{ "Name": "empty-queue" }, { "Name": "full-queue" }],
                  "Topics": [
                    {
                      "Name": "events",
                      "Subscriptions": [
                        {
                          "Name": "empty-sub",
                          "Rules": [{
                            "Name": "empty",
                            "Properties": {
                              "FilterType": "Sql",
                              "SqlFilter": { "SqlExpression": "region = 'empty'" }
                            }
                          }]
                        },
                        {
                          "Name": "full-sub",
                          "Rules": [{
                            "Name": "full",
                            "Properties": {
                              "FilterType": "Sql",
                              "SqlFilter": { "SqlExpression": "region = 'full'" }
                            }
                          }]
                        }
                      ]
                    },
                    { "Name": "empty-topic", "Subscriptions": [{ "Name": "only-sub" }] },
                    { "Name": "busy-topic", "Subscriptions": [{ "Name": "busy-sub" }] }
                  ]
                }]
              }
            }
            """;
        const string updated = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Queues": [],
                  "Topics": [{
                    "Name": "events",
                    "Subscriptions": [{
                      "Name": "full-sub",
                      "Rules": [{
                        "Name": "full",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "region = 'full'" }
                        }
                      }]
                    }]
                  }]
                }]
              }
            }
            """;
        await File.WriteAllTextAsync(path, initial);
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(options => options.ConfigurationPath = path);
            await using var client = host.CreateClient();
            await using var queueSender = client.CreateSender("full-queue");
            await queueSender.SendMessageAsync(new ServiceBusMessage("keep-queue"));
            await using var topicSender = client.CreateSender("events");
            await topicSender.SendMessageAsync(new ServiceBusMessage("keep-subscription")
            {
                ApplicationProperties = { ["region"] = "full" }
            });
            await using var busySender = client.CreateSender("busy-topic");
            await busySender.SendMessageAsync(new ServiceBusMessage("keep-topic"));

            await File.WriteAllTextAsync(path, updated);
            ConfigurationReloadResult result = await host.ReloadConfigurationAsync();

            Assert.True(result.Applied);
            Assert.Contains("queue empty-queue", result.Removed);
            Assert.Contains("subscription events/empty-sub", result.Removed);
            Assert.Contains("topic empty-topic", result.Removed);
            Assert.Contains("queue full-queue", result.Retained);
            Assert.Contains("topic busy-topic", result.Retained);

            Assert.False((await host.Administration.QueueExistsAsync("empty-queue")).Value);
            Assert.True((await host.Administration.QueueExistsAsync("full-queue")).Value);
            await using var queueReceiver = client.CreateReceiver("full-queue");
            Assert.Equal("keep-queue",
                (await queueReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());

            Assert.False((await host.Administration.SubscriptionExistsAsync("events", "empty-sub")).Value);
            Assert.True((await host.Administration.SubscriptionExistsAsync("events", "full-sub")).Value);
            await using var subReceiver = client.CreateReceiver("events", "full-sub");
            Assert.Equal("keep-subscription",
                (await subReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());

            Assert.False((await host.Administration.TopicExistsAsync("empty-topic")).Value);
            Assert.True((await host.Administration.TopicExistsAsync("busy-topic")).Value);
            await using var busyReceiver = client.CreateReceiver("busy-topic", "busy-sub");
            Assert.Equal("keep-topic",
                (await busyReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)))?.Body.ToString());
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Editable_configuration_rule_and_setting_edits_survive_reload_and_sqlite_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reload-editable-");
        var path = Path.Combine(directory.FullName, "Config.json");
        var database = Path.Combine(directory.FullName, "broker.db");
        await File.WriteAllTextAsync(path, EditableRuleConfig("region = 'west'", "SET version = 'v1'", "region = 'keep'"));
        void Configure(ServiceBusLiteOptions options)
        {
            options.ConfigurationPath = path;
            options.DatabasePath = database;
            options.AllowConfigurationEdits = true;
        }

        try
        {
            await using (var host = await ServiceBusLiteHost.StartAsync(Configure))
            {
                var rule = (await host.Administration.GetRuleAsync("events", "west", "route")).Value;
                rule.Filter = new AdminSqlRuleFilter("region = 'edited'");
                rule.Action = new SqlRuleAction("SET version = 'edited'");
                await host.Administration.UpdateRuleAsync("events", "west", rule);

                var subscription = (await host.Administration.GetSubscriptionAsync("events", "west")).Value;
                subscription.MaxDeliveryCount = 7;
                await host.Administration.UpdateSubscriptionAsync(subscription);
            }

            await using (var restarted = await ServiceBusLiteHost.StartAsync(Configure))
            {
                var route = (await restarted.Administration.GetRuleAsync("events", "west", "route")).Value;
                Assert.Equal("region = 'edited'", Assert.IsType<AdminSqlRuleFilter>(route.Filter).SqlExpression);
                Assert.Equal("SET version = 'edited'", Assert.IsType<SqlRuleAction>(route.Action).SqlExpression);
                var keep = (await restarted.Administration.GetRuleAsync("events", "west", "keep")).Value;
                Assert.Equal("region = 'keep'", Assert.IsType<AdminSqlRuleFilter>(keep.Filter).SqlExpression);
                Assert.Equal(7, (await restarted.Administration.GetSubscriptionAsync("events", "west")).Value.MaxDeliveryCount);

                await File.WriteAllTextAsync(path,
                    EditableRuleConfig("region = 'config-again'", "SET version = 'config'", "region = 'reloaded'"));
                var reload = await restarted.ReloadConfigurationAsync();
                Assert.True(reload.Applied);
                route = (await restarted.Administration.GetRuleAsync("events", "west", "route")).Value;
                Assert.Equal("region = 'edited'", Assert.IsType<AdminSqlRuleFilter>(route.Filter).SqlExpression);
                Assert.Equal("SET version = 'edited'", Assert.IsType<SqlRuleAction>(route.Action).SqlExpression);
                keep = (await restarted.Administration.GetRuleAsync("events", "west", "keep")).Value;
                Assert.Equal("region = 'reloaded'", Assert.IsType<AdminSqlRuleFilter>(keep.Filter).SqlExpression);
                Assert.Equal(7, (await restarted.Administration.GetSubscriptionAsync("events", "west")).Value.MaxDeliveryCount);
            }

            await using (var afterRestart = await ServiceBusLiteHost.StartAsync(Configure))
            {
                var route = (await afterRestart.Administration.GetRuleAsync("events", "west", "route")).Value;
                Assert.Equal("region = 'edited'", Assert.IsType<AdminSqlRuleFilter>(route.Filter).SqlExpression);
                Assert.Equal("SET version = 'edited'", Assert.IsType<SqlRuleAction>(route.Action).SqlExpression);
                var keep = (await afterRestart.Administration.GetRuleAsync("events", "west", "keep")).Value;
                Assert.Equal("region = 'reloaded'", Assert.IsType<AdminSqlRuleFilter>(keep.Filter).SqlExpression);
                Assert.Equal(7, (await afterRestart.Administration.GetSubscriptionAsync("events", "west")).Value.MaxDeliveryCount);

                await using var client = afterRestart.CreateClient();
                await using var sender = client.CreateSender("events");
                await using var west = client.CreateReceiver("events", "west");
                await sender.SendMessageAsync(new ServiceBusMessage("edited-route")
                {
                    ApplicationProperties = { ["region"] = "edited" }
                });
                var received = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(received);
                Assert.Equal("edited", received.ApplicationProperties["version"]);
                await west.CompleteMessageAsync(received);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Watch_configuration_applies_valid_updates_after_debounce()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reload-watch-");
        var path = Path.Combine(directory.FullName, "Config.json");
        await File.WriteAllTextAsync(path, InitialRuleConfig);
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.ConfigurationPath = path;
                options.WatchConfiguration = true;
            });
            await File.WriteAllTextAsync(path, UpdatedRuleConfig);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!(await host.Administration.QueueExistsAsync("added-queue", timeout.Token)).Value)
            {
                await Task.Delay(100, timeout.Token);
            }

            Assert.True((await host.Administration.TopicExistsAsync("added-topic", timeout.Token)).Value);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static string EditableRuleConfig(string routeFilter, string routeAction, string keepFilter) => $$"""
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "local",
              "Topics": [{
                "Name": "events",
                "Subscriptions": [{
                  "Name": "west",
                  "Rules": [
                    {
                      "Name": "route",
                      "Properties": {
                        "FilterType": "Sql",
                        "SqlFilter": { "SqlExpression": "{{routeFilter}}" },
                        "Action": { "SqlExpression": "{{routeAction}}" }
                      }
                    },
                    {
                      "Name": "keep",
                      "Properties": {
                        "FilterType": "Sql",
                        "SqlFilter": { "SqlExpression": "{{keepFilter}}" }
                      }
                    }
                  ]
                }]
              }]
            }]
          }
        }
        """;
}
