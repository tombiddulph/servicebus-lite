using System.Net;
using System.Xml.Linq;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Administration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("administration")]
public sealed class AdministrationAtomTests
{
    [Fact]
    public async Task Queue_atom_routes_support_crud_feeds_casing_ids_pagination_and_validation()
    {
        using var store = new QueueMetadataStore();
        await using var server = await NativeAdministrationServer.StartAsync(store, isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);
        XNamespace atom = AdministrationTestSupport.Atom;
        XNamespace serviceBus = AdministrationTestSupport.ServiceBus;

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "OrderQueue", AdministrationTestSupport.QueueEntry("8")))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("application/atom+xml", response.Content.Headers.ContentType?.MediaType);
            var entry = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal($"http://127.0.0.1:{server.Port}/OrderQueue", entry.Element(atom + "id")?.Value);
            Assert.Equal("OrderQueue", entry.Element(atom + "title")?.Value);
            XElement description = entry.Element(atom + "content")!.Element(serviceBus + "QueueDescription")!;
            Assert.Equal("8", description.Element(serviceBus + "MaxDeliveryCount")?.Value);
            Assert.NotNull(description.Element(serviceBus + "LockDuration"));
            Assert.NotNull(description.Element(serviceBus + "MaxSizeInMegabytes"));
        }

        using (var response = await http.GetAsync("/orderqueue"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var entry = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal("OrderQueue", entry.Element(atom + "title")?.Value);
        }

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "another", AdministrationTestSupport.QueueEntry()))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        using (var response = await http.GetAsync("/$Resources/Queues?$skip=0&$top=1"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var feed = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Single(feed.Elements(atom + "entry"));
            XElement next = Assert.Single(feed.Elements(atom + "link"),
                link => link.Attribute("rel")?.Value == "next");
            Assert.Contains("$skip=1&$top=1", next.Attribute("href")?.Value, StringComparison.Ordinal);
        }

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "orderqueue", AdministrationTestSupport.QueueEntry("7"), ifMatch: true))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        Assert.Contains("MaxDeliveryCount", store.Get("OrderQueue")!.DescriptionXml);
        Assert.Contains(">7<", store.Get("OrderQueue")!.DescriptionXml);
        using (var duplicate = await AdministrationTestSupport.PutAtomAsync(
            http, "ORDERQUEUE", AdministrationTestSupport.QueueEntry()))
        {
            Assert.Equal(HttpStatusCode.Conflict, duplicate.StatusCode);
        }

        using (var missing = await AdministrationTestSupport.PutAtomAsync(
            http, "missing", AdministrationTestSupport.QueueEntry(), ifMatch: true))
        {
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        using (var wrongMethod = await http.PostAsync("/$Resources/queues", new StringContent("")))
        {
            Assert.Equal(HttpStatusCode.MethodNotAllowed, wrongMethod.StatusCode);
        }

        using (var deleted = await http.DeleteAsync("/orderqueue"))
        {
            Assert.Equal(HttpStatusCode.OK, deleted.StatusCode);
        }

        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/orderqueue")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.DeleteAsync("/orderqueue")).StatusCode);
        Assert.Null(store.Get("OrderQueue"));
    }

    [Fact]
    public async Task Queue_atom_puts_reject_invalid_or_ambiguous_descriptions_without_storing()
    {
        await using var server = await NativeAdministrationServer.StartAsync(isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);
        const string description =
            """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" />""";
        string duplicate = $"""
            <entry xmlns="http://www.w3.org/2005/Atom"><content>{description}{description}</content></entry>
            """;
        string emptyEntry = """<entry xmlns="http://www.w3.org/2005/Atom"><content /></entry>""";

        foreach (string body in new[] { "<broken", "<!DOCTYPE entry><entry/>", duplicate, emptyEntry })
        {
            using var response = await AdministrationTestSupport.PutAtomAsync(http, "orders", body);
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        }

        Assert.Empty(server.Store.GetAll());
        using var oversized = await http.PutAsync("orders",
            new StringContent(new string('x', 300 * 1024)));
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, oversized.StatusCode);
        Assert.Empty(server.Store.GetAll());
    }

    [Fact]
    public async Task Topic_subscription_and_rule_atom_routes_reuse_the_shared_handlers()
    {
        using var store = new QueueMetadataStore();
        await using var server = await NativeAdministrationServer.StartAsync(store, isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);
        XNamespace atom = AdministrationTestSupport.Atom;
        XNamespace serviceBus = AdministrationTestSupport.ServiceBus;

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "events", AdministrationTestSupport.TopicEntry("PT4H")))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var entry = XElement.Parse(await response.Content.ReadAsStringAsync());
            XElement description = entry.Element(atom + "content")!.Element(serviceBus + "TopicDescription")!;
            Assert.Equal("PT4H", description.Element(serviceBus + "DefaultMessageTimeToLive")?.Value);
        }

        using (var response = await http.GetAsync("/$Resources/topics"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var feed = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal("events", Assert.Single(feed.Elements(atom + "entry")).Element(atom + "title")?.Value);
        }

        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/events")).StatusCode);
        using (var missingTopic = await http.GetAsync("/missing/Subscriptions"))
        {
            Assert.Equal(HttpStatusCode.NotFound, missingTopic.StatusCode);
        }

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "events/Subscriptions/west", AdministrationTestSupport.SubscriptionEntry()))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var entry = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal("west", entry.Element(atom + "title")?.Value);
            Assert.NotNull(entry.Element(atom + "content")!.Element(serviceBus + "SubscriptionDescription"));
        }

        using (var response = await http.GetAsync("/events/Subscriptions"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var feed = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal("west", Assert.Single(feed.Elements(atom + "entry")).Element(atom + "title")?.Value);
        }

        using (var duplicate = await AdministrationTestSupport.PutAtomAsync(
            http, "events/Subscriptions/west", AdministrationTestSupport.SubscriptionEntry()))
        {
            Assert.Equal(HttpStatusCode.Conflict, duplicate.StatusCode);
        }

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "events/Subscriptions/west/Rules/only-west",
            AdministrationTestSupport.RuleEntry("only-west", "region='west'")))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var entry = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal("only-west", entry.Element(atom + "title")?.Value);
        }

        using (var response = await http.GetAsync("/events/Subscriptions/west/Rules/only-west"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var entry = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Contains("region='west'", entry.ToString(), StringComparison.Ordinal);
        }

        using (var mismatched = await AdministrationTestSupport.PutAtomAsync(
            http, "events/Subscriptions/west/Rules/only-west",
            AdministrationTestSupport.RuleEntry("other")))
        {
            Assert.Equal(HttpStatusCode.BadRequest, mismatched.StatusCode);
        }

        using (var response = await http.GetAsync("/events/Subscriptions/west/Rules"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var feed = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Contains(feed.Elements(atom + "entry"),
                entry => entry.Element(atom + "title")?.Value == "only-west");
        }

        using (var response = await http.DeleteAsync("/events/Subscriptions/west/Rules/only-west"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        Assert.Equal(HttpStatusCode.NotFound,
            (await http.DeleteAsync("/events/Subscriptions/west/Rules/only-west")).StatusCode);
        Assert.Equal(HttpStatusCode.OK,
            (await http.DeleteAsync("/events/Subscriptions/west")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound,
            (await http.GetAsync("/events/Subscriptions/west")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await http.DeleteAsync("/events")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/events")).StatusCode);
    }

    [Fact]
    public async Task Seeded_configuration_is_listed_and_configured_topics_stay_read_only()
    {
        const string json = """
            {
              "UserConfig": {
                "Namespaces": [
                  {
                    "Name": "sbemulatorns",
                    "Queues": [ { "Name": "configured-queue" } ],
                    "Topics": [
                      {
                        "Name": "configured-topic",
                        "Subscriptions": [
                          {
                            "Name": "configured-sub",
                            "Rules": [
                              {
                                "Name": "configured-rule",
                                "Properties": {
                                  "FilterType": "Sql",
                                  "SqlFilter": { "SqlExpression": "1=1" }
                                }
                              }
                            ]
                          }
                        ]
                      }
                    ]
                  }
                ]
              }
            }
            """;
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(json), _ => Assert.Fail("Unexpected configuration warning."));
        await using var server = await NativeAdministrationServer.StartAsync(store, isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);
        XNamespace atom = AdministrationTestSupport.Atom;

        using (var response = await http.GetAsync("/$Resources/queues"))
        {
            var feed = XElement.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal("configured-queue",
                Assert.Single(feed.Elements(atom + "entry")).Element(atom + "title")?.Value);
        }

        using (var response = await AdministrationTestSupport.PutAtomAsync(
            http, "configured-queue", AdministrationTestSupport.QueueEntry("5"), ifMatch: true))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/configured-topic")).StatusCode);
        using (var update = await AdministrationTestSupport.PutAtomAsync(
            http, "configured-topic", AdministrationTestSupport.TopicEntry("PT2H"), ifMatch: true))
        {
            Assert.Equal(HttpStatusCode.Conflict, update.StatusCode);
        }

        using (var delete = await http.DeleteAsync("/configured-topic"))
        {
            Assert.Equal(HttpStatusCode.Conflict, delete.StatusCode);
        }

        using (var addSubscription = await AdministrationTestSupport.PutAtomAsync(
            http, "configured-topic/Subscriptions/new-sub", AdministrationTestSupport.SubscriptionEntry()))
        {
            Assert.Equal(HttpStatusCode.Conflict, addSubscription.StatusCode);
        }

        using (var deleteRule = await http.DeleteAsync(
            "/configured-topic/Subscriptions/configured-sub/Rules/configured-rule"))
        {
            Assert.Equal(HttpStatusCode.Conflict, deleteRule.StatusCode);
        }

        Assert.Equal(HttpStatusCode.OK,
            (await http.GetAsync("/configured-topic/Subscriptions/configured-sub/Rules/configured-rule")).StatusCode);
    }


    [Fact]
    public async Task Atom_responses_include_runtime_metadata_required_by_official_clients()
    {
        using var store = new QueueMetadataStore();
        await using var server = await NativeAdministrationServer.StartAsync(store, isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);
        XNamespace atom = AdministrationTestSupport.Atom;
        XNamespace serviceBus = AdministrationTestSupport.ServiceBus;
        XNamespace serviceBusMetrics = "http://schemas.microsoft.com/netservices/2011/06/servicebus";

        using (var response = await http.GetAsync("/$namespaceinfo"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            XElement info = XElement.Parse(await response.Content.ReadAsStringAsync())
                .Element(atom + "content")!.Element(serviceBus + "NamespaceInfo")!;
            Assert.Equal("Standard", info.Element(serviceBus + "MessagingSKU")?.Value);
            Assert.True(DateTimeOffset.TryParse(info.Element(serviceBus + "CreatedTime")?.Value, out _));
            Assert.True(DateTimeOffset.TryParse(info.Element(serviceBus + "ModifiedTime")?.Value, out _));
        }

        using (await AdministrationTestSupport.PutAtomAsync(http, "metadata-queue",
            AdministrationTestSupport.QueueEntry("4")))
        {
        }
        using (var response = await http.GetAsync("/metadata-queue"))
        {
            XElement description = XElement.Parse(await response.Content.ReadAsStringAsync())
                .Element(atom + "content")!.Element(serviceBus + "QueueDescription")!;
            Assert.True(DateTimeOffset.TryParse(description.Element(serviceBus + "CreatedAt")?.Value, out _));
            Assert.Equal("256", description.Element(serviceBus + "MaxMessageSizeInKilobytes")?.Value);
            Assert.NotNull(description.Element(serviceBus + "CountDetails")?
                .Element(serviceBusMetrics + "ActiveMessageCount"));
        }

        using (await AdministrationTestSupport.PutAtomAsync(http, "metadata-topic",
            AdministrationTestSupport.TopicEntry()))
        {
        }
        using (var response = await http.GetAsync("/metadata-topic"))
        {
            XElement description = XElement.Parse(await response.Content.ReadAsStringAsync())
                .Element(atom + "content")!.Element(serviceBus + "TopicDescription")!;
            Assert.Equal("false", description.Element(serviceBus + "EnableSubscriptionPartitioning")?.Value);
            Assert.Equal("256", description.Element(serviceBus + "MaxMessageSizeInKilobytes")?.Value);
            Assert.True(DateTimeOffset.TryParse(description.Element(serviceBus + "UpdatedAt")?.Value, out _));
        }

        using (await AdministrationTestSupport.PutAtomAsync(http, "metadata-topic/Subscriptions/sub",
            AdministrationTestSupport.SubscriptionEntry()))
        {
        }
        using (var response = await http.GetAsync("/metadata-topic/Subscriptions/sub"))
        {
            XElement description = XElement.Parse(await response.Content.ReadAsStringAsync())
                .Element(atom + "content")!.Element(serviceBus + "SubscriptionDescription")!;
            Assert.Equal("PT1M", description.Element(serviceBus + "LockDuration")?.Value);
            Assert.Equal("10", description.Element(serviceBus + "MaxDeliveryCount")?.Value);
            Assert.True(DateTimeOffset.TryParse(description.Element(serviceBus + "CreatedAt")?.Value, out _));
            Assert.NotNull(description.Element(serviceBus + "CountDetails")?
                .Element(serviceBusMetrics + "TransferMessageCount"));
        }

        using (await AdministrationTestSupport.PutAtomAsync(
            http, "metadata-topic/Subscriptions/sub/Rules/rule",
            AdministrationTestSupport.RuleEntry("rule")))
        {
        }
        using (var response = await http.GetAsync("/metadata-topic/Subscriptions/sub/Rules/rule"))
        {
            XElement rule = XElement.Parse(await response.Content.ReadAsStringAsync())
                .Element(atom + "content")!.Element(serviceBus + "RuleDescription")!;
            XElement action = rule.Element(serviceBus + "Action")!;
            Assert.Equal("EmptyRuleAction", action.Attribute(AdministrationTestSupport.Xsi + "type")?.Value);
        }
    }

    [Fact]
    public async Task Durable_queue_topic_subscription_and_rule_metadata_survives_restart()
    {
        string directory = Directory.CreateTempSubdirectory("sbl-native-admin-").FullName;
        string path = Path.Combine(directory, "broker.db");
        try
        {
            using (var firstStore = new QueueMetadataStore(path))
            {
                await using var first = await NativeAdministrationServer.StartAsync(firstStore, isReady: () => true);
                using var http = AdministrationTestSupport.Client(first);
                using (var response = await AdministrationTestSupport.PutAtomAsync(
                    http, "durable-queue", AdministrationTestSupport.QueueEntry("6")))
                {
                    Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                }

                using (var response = await AdministrationTestSupport.PutAtomAsync(
                    http, "durable-topic", AdministrationTestSupport.TopicEntry()))
                {
                    Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                }

                using (var response = await AdministrationTestSupport.PutAtomAsync(
                    http, "durable-topic/Subscriptions/durable-sub", AdministrationTestSupport.SubscriptionEntry()))
                {
                    Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                }

                using (var response = await AdministrationTestSupport.PutAtomAsync(
                    http, "durable-topic/Subscriptions/durable-sub/Rules/durable-rule",
                    AdministrationTestSupport.RuleEntry("durable-rule", "1=1")))
                {
                    Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                }
            }

            using var reopenedStore = new QueueMetadataStore(path);
            await using var reopened = await NativeAdministrationServer.StartAsync(reopenedStore, isReady: () => true);
            using var reopenedHttp = AdministrationTestSupport.Client(reopened);
            Assert.Equal(HttpStatusCode.OK, (await reopenedHttp.GetAsync("/durable-queue")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await reopenedHttp.GetAsync("/durable-topic")).StatusCode);
            Assert.Equal(HttpStatusCode.OK,
                (await reopenedHttp.GetAsync("/durable-topic/Subscriptions/durable-sub")).StatusCode);
            Assert.Equal(HttpStatusCode.OK,
                (await reopenedHttp.GetAsync(
                    "/durable-topic/Subscriptions/durable-sub/Rules/durable-rule")).StatusCode);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }
}
