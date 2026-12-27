using System.Net.Http.Json;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class CompanionLifecycleTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disconnecting_explorer_and_mcp_does_not_interrupt_pending_sdk_receive(
        bool sqlite
    )
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        await using var broker = await DiagnosticFixture.StartAsync(sqlite, seedBilling: false);
        await using var receiver = broker.Client.CreateReceiver("billing-empty");
        await using var sender = broker.Client.CreateSender("billing-empty");
        var mcp = await McpHost.StartAsync(broker.Instance, timeout.Token);
        ExplorerHostServer? explorer = null;
        try
        {
            explorer = await ExplorerHostServer.StartAsync(
                new ExplorerHostOptions
                {
                    Port = 0,
                    LocalManagement = new LocalManagementClientOptions
                    {
                        Instance = broker.Instance,
                        ConnectTimeout = TimeSpan.FromSeconds(2),
                        RequestTimeout = TimeSpan.FromSeconds(10),
                    },
                },
                timeout.Token
            );
            using var http = new HttpClient { BaseAddress = explorer.Endpoint };
            _ = await http.GetFromJsonAsync<JsonElement>(
                "/$explorer/api/v1/namespace",
                timeout.Token
            );
            _ = await mcp.GetNamespaceAsync().WaitAsync(timeout.Token);

            var pending = receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(20), timeout.Token);
            while (
                !broker
                    .Host.GetAmqpSnapshot()
                    .Links.Any(link =>
                        link.Role == "Receiver"
                        && string.Equals(
                            link.EntityPath,
                            "billing-empty",
                            StringComparison.OrdinalIgnoreCase
                        )
                    )
            )
            {
                Assert.False(pending.IsCompleted);
                await Task.Delay(25, timeout.Token);
            }
            Assert.False(pending.IsCompleted);
            await explorer.DisposeAsync().AsTask().WaitAsync(timeout.Token);
            explorer = null;
            await mcp.DisposeAsync().AsTask().WaitAsync(timeout.Token);
            mcp = null!;

            await sender.SendMessageAsync(new ServiceBusMessage("after-disconnect"), timeout.Token);
            var message = await pending.WaitAsync(timeout.Token);
            Assert.NotNull(message);
            Assert.Equal("after-disconnect", message.Body.ToString());
            await receiver.CompleteMessageAsync(message, timeout.Token);
        }
        finally
        {
            if (explorer is not null)
            {
                await explorer.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            }
            if (mcp is not null)
            {
                await mcp.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            }
        }
    }
}
