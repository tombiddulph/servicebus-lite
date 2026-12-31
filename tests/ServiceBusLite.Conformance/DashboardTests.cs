using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Management;
using ServiceBusLite.Tool;
using XenoAtom.Terminal;
using XenoAtom.Terminal.Backends;
using XenoAtom.Terminal.UI;
using XenoAtom.Terminal.UI.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class DashboardTests
{
    [Fact]
    public async Task Inspects_a_message_without_changing_it_and_navigates_at_compact_width()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        using var host = new AmqpHost(port);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sender = (IMessageSender)reader;
        await sender.SendAsync(new(queue, "first"u8.ToArray(), MessageId: "first"), default);
        await sender.SendAsync(new(queue, "hello\nworld"u8.ToArray(), MessageId: "second"), default);
        var before = await reader.ListMessagesAsync(new(queue), default);

        var dashboard = new Dashboard(reader, (IActivityReader)reader, () => null, CancellationToken.None);
        using var terminal = new TerminalInstance(new InMemoryTerminalBackend());
        await using var app = new TerminalApp(dashboard, terminal, new TerminalAppOptions());
        using (var driver = new TerminalAppDriver(app))
        {
            driver.Start();
            driver.Resize(50, 20);
            Assert.Contains("orders", Refresh());
            driver.SendKey(TerminalKey.Enter);
            Assert.Contains("second", Refresh());
            driver.SendKey(TerminalKey.Down);
            Refresh();
            driver.SendKey(TerminalKey.Enter);
            Assert.Contains(@"hello\u000aworld", Refresh());
            driver.SendKey(TerminalKey.Escape);
            Assert.DoesNotContain("hello", Refresh());
            driver.SendKey('d');
            Assert.Contains("DeadLetter messages, page 1 (empty)", Refresh());
            driver.SendKey('q');
            Assert.True(driver.IsStopRequested);

            string Refresh()
            {
                // The stepped driver must stay on the thread that started it.
#pragma warning disable xUnit1031
                dashboard.Refresh().GetAwaiter().GetResult();
#pragma warning restore xUnit1031
                driver.Tick();
                return driver.Screen.GetText();
            }
        }

        Assert.Equal(before.Items, (await reader.ListMessagesAsync(new(queue), default)).Items);
    }
}
