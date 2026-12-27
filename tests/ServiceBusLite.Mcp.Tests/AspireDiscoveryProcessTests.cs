using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class AspireDiscoveryProcessTests
{
    [Fact]
    public async Task Native_broker_is_discovered_by_mcp_stdio_without_aspire_runtime()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var directory = Path.Combine(Path.GetTempPath(), "sbl discovery " + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        var instance = "test" + Guid.NewGuid().ToString("N")[..16];
        var identity = AspireManagementIdentity.Create(directory, "messaging");
        var descriptor = LocalManagementChannel.GetDescriptorPath(instance);
        var brokerPath = typeof(AspireDiscoveryProcessTests).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
            .Single(a => a.Key == "NativeBrokerPath").Value!;
        using var firstPort = new TcpListener(IPAddress.Loopback, 0);
        using var secondPort = new TcpListener(IPAddress.Loopback, 0);
        firstPort.Start();
        secondPort.Start();
        var amqpPort = ((IPEndPoint)firstPort.LocalEndpoint).Port;
        var adminPort = ((IPEndPoint)secondPort.LocalEndpoint).Port;
        firstPort.Stop();
        secondPort.Stop();

        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = directory,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true
        };
        start.ArgumentList.Add(brokerPath);
        foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)).ToArray())
        {
            start.Environment.Remove(key);
        }
        start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqpPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = adminPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] = "true";
        start.Environment[LocalManagementChannel.InstanceEnvironmentVariable] = instance;
        start.Environment[AspireManagementIdentity.IdentityEnvironmentVariable] = identity;

        using var broker = new Process { StartInfo = start };
        var started = false;
        try
        {
            Assert.True(broker.Start());
            started = true;
            var output = broker.StandardOutput.ReadToEndAsync();
            var error = broker.StandardError.ReadToEndAsync();
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                Assert.False(broker.HasExited, "The native broker exited before discovery became available.");
                try
                {
                    Assert.Equal(instance, await AspireManagementDiscovery.ResolveAsync(identity, cancellationToken: ct));
                    break;
                }
                catch (LocalChannelException)
                {
                    await Task.Delay(100, ct);
                }
            }

            await using (var host = await McpHost.StartDiscoveredAsync(directory, "messaging"))
            {
                var result = await host.GetNamespaceAsync().WaitAsync(ct);
                Assert.True(result.GetProperty("ready").GetBoolean());
                Assert.DoesNotContain(identity, host.StandardError, StringComparison.Ordinal);
            }
            broker.Kill(entireProcessTree: true);
            await broker.WaitForExitAsync(ct);
            await Task.WhenAll(output, error).WaitAsync(ct);
            var stale = await Assert.ThrowsAsync<LocalChannelException>(() => AspireManagementDiscovery.ResolveAsync(identity));
            Assert.Contains("stale", stale.Message, StringComparison.OrdinalIgnoreCase);
            Assert.False(File.Exists(descriptor));
            Assert.False(File.Exists(descriptor + ".aspire"));
        }
        finally
        {
            if (started && !broker.HasExited)
            {
                broker.Kill(entireProcessTree: true);
                await broker.WaitForExitAsync();
            }
            // This test owns a unique instance and has already stopped its broker.
            try { await AspireManagementDiscovery.ResolveAsync(identity); }
            catch (LocalChannelException) { }
            File.Delete(descriptor + ".lock");
            if (!OperatingSystem.IsWindows())
            {
                // An abrupt broker exit can leave its Unix-domain socket behind.
                File.Delete(Path.Combine(Path.GetTempPath(), "CoreFxPipe_" + LocalManagementChannel.GetPipeName(instance)));
            }
            Directory.Delete(directory, recursive: true);
        }
    }
}
