using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Differential;

[Collection("differential-conformance")]
public sealed class BehavioralReferenceLoopbackTests
{
    [Fact]
    public async Task Reference_path_preflights_compares_and_cleans_up_on_loopback()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(
            store,
            ct,
            isReady: () => host.IsReady
        );
        static string Connection(int port) =>
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
        var variables = new Dictionary<string, string?>
        {
            [ReferenceTargetEnvironment.TargetVariable] = "MicrosoftEmulator",
            ["SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET"] = "YES",
            ["SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING"] = Connection(port),
            ["SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING"] = Connection(server.Port),
        };
        var configuration = ReferenceTargetEnvironment.Load(name =>
            variables.GetValueOrDefault(name)
        );
        string[] actual;
        await using (
            var reference = await DifferentialTarget.StartReferenceAsync(configuration, ct)
        )
        {
            actual = await BehavioralCompatibilityScenarios.RunAsync("Forwarding", reference, ct);
        }
        await using var local = await DifferentialTarget.StartLocalAsync(false, ct);
        var expected = await BehavioralCompatibilityScenarios.RunAsync("Forwarding", local, ct);
        Assert.Equal(expected, actual);
        var admin = new ServiceBusAdministrationClient(Connection(server.Port));
        await foreach (var _ in admin.GetQueuesAsync(ct))
        {
            Assert.Fail("The reference target retained a queue after cleanup.");
        }
        await foreach (var _ in admin.GetTopicsAsync(ct))
        {
            Assert.Fail("The reference target retained a topic after cleanup.");
        }
    }
}
