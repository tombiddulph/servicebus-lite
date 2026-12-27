using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpForwardingAnalysisTests
{
    [Fact]
    public async Task Read_only_preview_distinguishes_proof_unknown_and_example_delivery()
    {
        const string config = """
            {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[
              {"Name":"source","Subscriptions":[
                {"Name":"regional","Properties":{"ForwardTo":"depot"},"Rules":[
                  {"Name":"dispatched","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"kind = 'dispatched'"}}}]},
                {"Name":"direct","Rules":[
                  {"Name":"direct-rule","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"kind = 'dispatched'"}}}]},
                {"Name":"unsupported","Rules":[
                  {"Name":"like","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"kind LIKE 'd%'"}}}]}
              ]},
              {"Name":"depot","Subscriptions":[
                {"Name":"returns","Rules":[
                  {"Name":"returned","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"kind IN ('returned', 'other')"}}}]}
              ]}
            ]}]}}
            """;
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(config), _ => { });
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        using var amqp = new AmqpHost(port, store);
        amqp.Start();
        var reader = amqp.CreateManagementReader(configFile: true);
        string instance = "sbl-proof-" + Guid.NewGuid().ToString("N")[..12];
        await using var server = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = reader,
                RoutingPreview = (IRoutingPreview)reader,
            }
        );
        await using var host = await McpHost.StartAsync(instance);
        var call = await host.CallToolAsync(
                "preview_routing",
                new Dictionary<string, object?>
                {
                    ["topic"] = "source",
                    ["properties"] = new Dictionary<string, string> { ["kind"] = "dispatched" },
                    ["recursive"] = true,
                }
            )
            .WaitAsync(TimeSpan.FromSeconds(15));
        JsonElement result = McpDiagnostics.AssertSuccess(call);
        Assert.Contains(result.GetProperty("analysis").EnumerateArray(), finding =>
            finding.GetProperty("classification").GetString() == "Contradiction"
        );
        Assert.Contains(result.GetProperty("analysis").EnumerateArray(), finding =>
            finding.GetProperty("classification").GetString() == "Unknown"
        );
        Assert.Contains(result.GetProperty("hops").EnumerateArray(), hop =>
            hop.GetProperty("outcome").GetString() == "NoMatch"
        );
        Assert.Contains(result.GetProperty("finalDeliveries").EnumerateArray(), delivery =>
            delivery.GetProperty("name").GetString() == "direct"
        );
        Assert.False(result.GetProperty("analysisTruncated").GetBoolean());
    }
}
