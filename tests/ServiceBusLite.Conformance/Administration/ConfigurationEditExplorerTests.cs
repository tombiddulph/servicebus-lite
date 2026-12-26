using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class ConfigurationEditExplorerTests
{
    private const string Config = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "local",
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

    [Fact]
    public async Task Explorer_reports_editable_configuration_and_applies_entity_and_rule_edits()
    {
        using var store = new QueueMetadataStore { AllowConfigurationEdits = true };
        store.SeedQueues(ConfigJsonParser.Parse(Config), Assert.Fail);
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader(configFile: true), store);
        using var http = await SessionAsync(server.Endpoint);

        var topics = await http.GetFromJsonAsync<JsonElement>("entities?kind=Topic&search=events");
        var topic = Assert.Single(topics.GetProperty("items").EnumerateArray());
        Assert.False(topic.GetProperty("configurationOwned").GetBoolean());
        Assert.True(topic.GetProperty("canEdit").GetBoolean());

        var subscriptions = await http.GetFromJsonAsync<JsonElement>(
            $"entities?kind=Subscription&topic=events&topicInstanceId={topic.GetProperty("id").GetProperty("instanceId").GetString()}");
        var subscription = Assert.Single(subscriptions.GetProperty("items").EnumerateArray());
        Assert.False(subscription.GetProperty("configurationOwned").GetBoolean());
        Assert.True(subscription.GetProperty("canEdit").GetBoolean());

        var rules = await http.GetFromJsonAsync<JsonElement>("rules?topic=events&subscription=west");
        Assert.False(rules.GetProperty("configurationOwned").GetBoolean());
        var version = rules.GetProperty("version").GetString();
        var target = new { kind = "Subscription", topic = "events", name = "west" };
        var rule = new { name = "route", sqlFilter = "region = 'east'", sqlAction = "SET version = 'edited'" };
        using (var updated = await http.PutAsJsonAsync("rule", new { target, rule, version }))
        {
            updated.EnsureSuccessStatusCode();
            var result = await updated.Content.ReadFromJsonAsync<JsonElement>();
            Assert.False(result.GetProperty("configurationOwned").GetBoolean());
            Assert.Equal("region = 'east'", result.GetProperty("rules")[0].GetProperty("sqlFilter").GetString());
        }

        var snapshot = await http.GetFromJsonAsync<JsonElement>(
            $"entity?kind=Subscription&name=west&topic=events");
        Assert.False(snapshot.GetProperty("configurationOwned").GetBoolean());
        using (var changed = await http.PutAsJsonAsync("entity", new
        {
            target,
            version = snapshot.GetProperty("version").GetString(),
            settings = new { maxDeliveryCount = 7 }
        }))
        {
            changed.EnsureSuccessStatusCode();
            var result = await changed.Content.ReadFromJsonAsync<JsonElement>();
            Assert.False(result.GetProperty("configurationOwned").GetBoolean());
            Assert.Equal(7, result.GetProperty("settings").GetProperty("maxDeliveryCount").GetInt32());
        }

        Assert.Equal("region = 'east'", Assert.IsType<ServiceBusLite.Broker.Configuration.SqlRuleFilter>(
            store.GetTopic("events")!.Configuration.Subscriptions[0].Rules[0].Filter).Expression);
        Assert.Equal(7, store.GetTopic("events")!.Configuration.Subscriptions[0].Properties.MaxDeliveryCount);
    }

    private static async Task<HttpClient> SessionAsync(Uri endpoint)
    {
        var http = new HttpClient { BaseAddress = new(endpoint, "/$explorer/api/v1/") };
        http.DefaultRequestHeaders.Add("Origin", endpoint.GetLeftPart(UriPartial.Authority));
        var bootstrap = await http.GetFromJsonAsync<JsonElement>("antiforgery");
        http.DefaultRequestHeaders.Add("RequestVerificationToken", bootstrap.GetProperty("requestToken").GetString());
        return http;
    }

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }
}
