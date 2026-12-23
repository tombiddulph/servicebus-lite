using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using ServiceBusLite.Administration;
using ServiceBusLite.Native.Administration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("administration")]
public sealed class AdministrationServerTests
{
    private const string QueueXml =
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" />""";

    [Fact]
    public async Task Health_is_gated_by_readiness_callback_and_answers_json()
    {
        bool ready = false;
        await using var server = await NativeAdministrationServer.StartAsync(isReady: () => ready);
        using var http = AdministrationTestSupport.Client(server);

        foreach (bool expectedReady in new[] { false, true, false })
        {
            ready = expectedReady;
            using var response = await http.GetAsync("/health");
            Assert.Equal(expectedReady ? HttpStatusCode.OK : HttpStatusCode.ServiceUnavailable, response.StatusCode);
            Assert.True(response.Headers.CacheControl?.NoStore);
            Assert.Equal("application/json", response.Content.Headers.ContentType?.MediaType);
            using var payload = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            Assert.Equal(expectedReady, payload.RootElement.GetProperty("ready").GetBoolean());
        }
    }

    [Fact]
    public async Task Missing_readiness_callback_is_not_faked_as_ready()
    {
        await using var server = await NativeAdministrationServer.StartAsync();
        using var http = AdministrationTestSupport.Client(server);
        using var response = await http.GetAsync("/health");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        using var payload = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        Assert.False(payload.RootElement.GetProperty("ready").GetBoolean());
    }

    [Fact]
    public async Task Shared_store_is_not_disposed_with_the_server()
    {
        using var store = new QueueMetadataStore();
        store.TryAdd(new QueueMetadata("orders", QueueXml));
        await using (var server = await NativeAdministrationServer.StartAsync(store))
        {
            Assert.Same(store, server.Store);
        }

        Assert.NotNull(store.Get("orders"));
        Assert.True(store.TryAdd(new QueueMetadata("after-dispose", QueueXml)));
    }

    [Fact]
    public async Task Stopping_and_disposing_the_server_releases_the_kestrel_port()
    {
        int port = FreePort();
        using var store = new QueueMetadataStore();
        var server = await NativeAdministrationServer.StartAsync(store, port: port, isReady: () => true);
        Task shutdown = server.WaitForShutdownAsync();
        await server.StopAsync();
        await shutdown.WaitAsync(TimeSpan.FromSeconds(10));
        await server.DisposeAsync();

        await using var restarted = await NativeAdministrationServer.StartAsync(
            store, port: port, isReady: () => true);
        using var http = AdministrationTestSupport.Client(restarted);
        using var response = await http.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task Canceled_startup_cleans_up_without_disposing_the_shared_store()
    {
        int port = FreePort();
        using var store = new QueueMetadataStore();
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            NativeAdministrationServer.StartAsync(store, canceled.Token, port: port, isReady: () => true));

        Assert.True(store.TryAdd(new QueueMetadata("after-cancel", QueueXml)));
        await using var restarted = await NativeAdministrationServer.StartAsync(
            store, port: port, isReady: () => true);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
