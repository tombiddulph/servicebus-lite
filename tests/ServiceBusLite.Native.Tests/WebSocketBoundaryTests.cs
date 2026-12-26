using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using ServiceBusLite.Native.Administration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class WebSocketBoundaryTests
{
    [Theory]
    [InlineData(false, null, null)]
    [InlineData(true, "Origin", "https://example.org")]
    [InlineData(true, "Sec-Fetch-Mode", "websocket")]
    public async Task Rejects_disabled_and_browser_upgrades(bool enabled, string? header, string? value)
    {
        using var host = StartHost();
        await using var server = await NativeAdministrationServer.StartAsync(host.Store,
            hooks: new NativeAdministrationHooks { WebSocketListener = enabled ? host.Listener : null });
        using var client = new ClientWebSocket();
        client.Options.AddSubProtocol("AMQPWSB10");
        if (header is not null)
        {
            client.Options.SetRequestHeader(header, value);
        }
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await Assert.ThrowsAsync<WebSocketException>(() => client.ConnectAsync(
            new Uri($"ws://127.0.0.1:{server.Port}/$servicebus/websocket"), deadline.Token));
    }

    [Fact]
    public async Task Stopping_admin_cancels_an_idle_upgrade_before_SASL()
    {
        using var host = StartHost();
        await using var server = await NativeAdministrationServer.StartAsync(host.Store,
            hooks: new NativeAdministrationHooks { WebSocketListener = host.Listener });
        using var client = new ClientWebSocket();
        client.Options.AddSubProtocol("AMQPWSB10");
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await client.ConnectAsync(new Uri($"ws://127.0.0.1:{server.Port}/$servicebus/websocket"), deadline.Token);
        await server.StopAsync(deadline.Token);
        Assert.False(deadline.IsCancellationRequested);
    }

    private static AmqpHost StartHost()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        var host = new AmqpHost(port);
        host.Start();
        return host;
    }
}
