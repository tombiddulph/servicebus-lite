using System.Net.Http.Json;
using System.Text.Json;
using ModelContextProtocol.Protocol;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class McpHostTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task Initializes_and_lists_tools_offline_then_connects_lazily_when_broker_starts()
    {
        await using var broker = TestBroker.Create();
        await using var host = await McpHost.StartAsync(broker.Instance);

        Assert.Equal("ServiceBusLite.Mcp", host.Client.ServerInfo.Name);
        Assert.False(string.IsNullOrWhiteSpace(host.Client.ServerInfo.Version));

        var tools = await host.Client.ListToolsAsync().AsTask().WaitAsync(Timeout);
        var namespaceTool = Assert.Single(tools, tool => tool.Name == "get_namespace");
        Assert.True(namespaceTool.ProtocolTool.Annotations?.ReadOnlyHint);
        using (var schema = JsonDocument.Parse(namespaceTool.JsonSchema.GetRawText()))
        {
            Assert.Equal(JsonValueKind.String, schema.RootElement.GetProperty("type").ValueKind);
            Assert.Equal("object", schema.RootElement.GetProperty("type").GetString());
            Assert.False(schema.RootElement.TryGetProperty("properties", out var properties) &&
                properties.EnumerateObject().Any());
        }

        var unavailable = McpTestProtocol.AssertError(await host.CallGetNamespaceAsync().WaitAsync(Timeout));
        Assert.Contains("unavailable", unavailable, StringComparison.OrdinalIgnoreCase);

        await broker.StartAsync("lazy-version", "SQLite");
        var root = await host.GetNamespaceAsync();
        Assert.Equal("lazy-version", root.GetProperty("version").GetString());
        Assert.Equal("SQLite", root.GetProperty("storageMode").GetString());
        string[] expectedFeatures = ["reader"];
        Assert.Equal(expectedFeatures, McpTestProtocol.Features(root));
    }

    [Fact]
    public async Task Reports_namespace_readiness_version_storage_mode_and_negotiated_features()
    {
        await using var broker = TestBroker.Create(fullCapabilities: true);
        await broker.StartAsync("2.3.4-test", "SQLite", ready: true);
        await using var host = await McpHost.StartAsync(broker.Instance);

        var result = await host.CallGetNamespaceAsync().WaitAsync(Timeout);
        var root = McpTestProtocol.AssertNamespaceSuccess(result);
        Assert.True(root.GetProperty("ready").GetBoolean());
        Assert.Equal("2.3.4-test", root.GetProperty("version").GetString());
        Assert.Equal("SQLite", root.GetProperty("storageMode").GetString());
        Assert.Equal(
            McpTestProtocol.FullFeatureNames.Order(StringComparer.Ordinal),
            McpTestProtocol.Features(root).Order(StringComparer.Ordinal));

        var serialized = McpTestProtocol.Text(result);
        Assert.DoesNotContain(broker.Capability!, serialized, StringComparison.Ordinal);
        Assert.DoesNotContain("management-v1", serialized, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("capability", serialized, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("SharedAccessKey", serialized, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(1, broker.Probe.Calls);

        broker.Probe.Summary = broker.Probe.Summary with { Ready = false };
        var notReady = await host.GetNamespaceAsync();
        Assert.False(notReady.GetProperty("ready").GetBoolean());
        Assert.Equal("2.3.4-test", notReady.GetProperty("version").GetString());
        Assert.Equal("SQLite", notReady.GetProperty("storageMode").GetString());
        Assert.Equal(2, broker.Probe.Calls);
    }

    [Fact]
    public async Task Isolates_named_instances_and_reports_only_each_brokers_features()
    {
        await using var first = TestBroker.Create(fullCapabilities: true);
        await using var second = TestBroker.Create(fullCapabilities: false);
        await first.StartAsync("alpha", "in-memory");
        await second.StartAsync("beta", "SQLite");
        await using var firstHost = await McpHost.StartAsync(first.Instance);
        await using var secondHost = await McpHost.StartAsync(second.Instance);

        var firstNamespace = await firstHost.GetNamespaceAsync();
        var secondNamespace = await secondHost.GetNamespaceAsync();
        Assert.Equal("alpha", firstNamespace.GetProperty("version").GetString());
        Assert.Equal("in-memory", firstNamespace.GetProperty("storageMode").GetString());
        Assert.Equal("beta", secondNamespace.GetProperty("version").GetString());
        Assert.Equal("SQLite", secondNamespace.GetProperty("storageMode").GetString());
        Assert.Equal(McpTestProtocol.FullFeatureNames.Order(StringComparer.Ordinal),
            McpTestProtocol.Features(firstNamespace).Order(StringComparer.Ordinal));
        Assert.Equal(["reader"], McpTestProtocol.Features(secondNamespace).Order(StringComparer.Ordinal));

        // Remove one instance while the other remains online; the matching host must not fall back or crosstalk.
        await first.StopAsync();
        var unavailable = McpTestProtocol.AssertError(await firstHost.CallGetNamespaceAsync().WaitAsync(Timeout));
        Assert.Contains("unavailable", unavailable, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("beta", (await secondHost.GetNamespaceAsync()).GetProperty("version").GetString());
        Assert.Equal(2, second.Probe.Calls);
    }

    [Fact]
    public async Task Reconnects_on_the_next_call_after_broker_restart()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync("before-restart", "in-memory");
        await using var host = await McpHost.StartAsync(broker.Instance);

        Assert.Equal("before-restart", (await host.GetNamespaceAsync()).GetProperty("version").GetString());
        var firstProbe = broker.Probe;
        Assert.Equal(1, firstProbe.Calls);

        await broker.StopAsync();
        var unavailable = McpTestProtocol.AssertError(await host.CallGetNamespaceAsync().WaitAsync(Timeout));
        Assert.Contains("unavailable", unavailable, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(1, firstProbe.Calls);

        await broker.StartAsync("after-restart", "SQLite");
        var reconnected = await host.GetNamespaceAsync();
        Assert.Equal("after-restart", reconnected.GetProperty("version").GetString());
        Assert.Equal("SQLite", reconnected.GetProperty("storageMode").GetString());
        Assert.Equal(1, broker.Probe.Calls);
        Assert.NotEqual(firstProbe, broker.Probe);
    }

    [Fact]
    public async Task Fails_outstanding_request_on_disconnect_without_replay_and_reconnects_next_call()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync("v1", "in-memory");
        await using var host = await McpHost.StartAsync(broker.Instance);
        Assert.Equal("v1", (await host.GetNamespaceAsync()).GetProperty("version").GetString());
        var firstProbe = broker.Probe;
        firstProbe.BeginBlocking();

        var pending = host.CallGetNamespaceAsync();
        await firstProbe.Entered.Task.WaitAsync(Timeout);
        await broker.StopAsync();
        await firstProbe.Cancelled.Task.WaitAsync(Timeout);

        var failed = McpTestProtocol.AssertError(await pending.WaitAsync(Timeout));
        Assert.Contains("unavailable", failed, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(2, firstProbe.Calls);

        await Task.Delay(150);
        Assert.Equal(2, firstProbe.Calls);

        await broker.StartAsync("v2", "SQLite");
        var reconnected = await host.GetNamespaceAsync();
        Assert.Equal("v2", reconnected.GetProperty("version").GetString());
        Assert.Equal("SQLite", reconnected.GetProperty("storageMode").GetString());
        Assert.Equal(2, firstProbe.Calls);
        Assert.Equal(1, broker.Probe.Calls);
    }

    [Fact]
    public async Task Cancels_the_active_request_without_replay_and_keeps_the_host_usable()
    {
        await using var broker = TestBroker.Create();
        await broker.StartAsync("cancel-version", "in-memory");
        await using var host = await McpHost.StartAsync(broker.Instance);
        var probe = broker.Probe;
        probe.BeginBlocking();

        // Use an explicit request id so the protocol cancellation notification targets this call.
        var requestId = new RequestId(42);
        using var cancellation = new CancellationTokenSource();
        var pending = host.CallGetNamespaceAsync(requestId, cancellation.Token);
        await probe.Entered.Task.WaitAsync(Timeout);
        await host.NotifyCancelledAsync(requestId);
        await probe.Cancelled.Task.WaitAsync(Timeout);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending.WaitAsync(Timeout));
        Assert.Equal(1, probe.Calls);

        probe.StopBlocking();
        var root = await host.GetNamespaceAsync();
        Assert.Equal("cancel-version", root.GetProperty("version").GetString());
        Assert.Equal(2, probe.Calls);
    }

    [Fact]
    public async Task Shuts_down_cleanly_on_stdio_eof_and_sanitizes_stderr()
    {
        await using var broker = TestBroker.Create(fullCapabilities: true);
        await broker.StartAsync("shutdown-version", "SQLite");
        var capability = broker.Capability!;
        var host = await McpHost.StartWithControlledStdinAsync(broker.Instance);
        Assert.Equal("shutdown-version", (await host.GetNamespaceAsync()).GetProperty("version").GetString());

        var completion = host.Client.Completion;
        await host.DisposeAsync();
        var details = await completion.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Null(details.Exception);
        Assert.Equal(0, host.ExitCode);
        Assert.DoesNotContain(capability, host.StandardError, StringComparison.Ordinal);
        Assert.DoesNotContain("management-v1", host.StandardError, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("capability", host.StandardError, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Coexists_with_a_connected_explorer_host_and_simultaneous_management_client()
    {
        await using var broker = TestBroker.Create(fullCapabilities: true);
        await broker.StartAsync("coexist", "in-memory");
        await using var host = await McpHost.StartAsync(broker.Instance);
        await using var explorer = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Instance = broker.Instance,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(10)
            }
        });
        await using var management = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = broker.Instance,
            ConnectTimeout = TimeSpan.FromSeconds(2),
            RequestTimeout = TimeSpan.FromSeconds(10)
        });
        using var http = new HttpClient { BaseAddress = explorer.Endpoint };

        var explorerNamespace = http.GetFromJsonAsync<JsonElement>("/$explorer/api/v1/namespace");
        var managementSummary = management.GetBrokerAsync(default);
        var mcpNamespace = host.GetNamespaceAsync();
        var explorerValue = await explorerNamespace.WaitAsync(Timeout);
        var managementValue = await managementSummary.WaitAsync(Timeout);
        var mcpValue = await mcpNamespace.WaitAsync(Timeout);

        Assert.Equal("coexist", explorerValue.GetProperty("version").GetString());
        Assert.Equal("in-memory", explorerValue.GetProperty("storageMode").GetString());
        Assert.Equal("coexist", managementValue.Version);
        Assert.Equal("in-memory", managementValue.StorageMode);
        Assert.Equal("coexist", mcpValue.GetProperty("version").GetString());
        Assert.Equal("in-memory", mcpValue.GetProperty("storageMode").GetString());
        Assert.Equal(McpTestProtocol.FullFeatureNames.Order(StringComparer.Ordinal),
            McpTestProtocol.Features(mcpValue).Order(StringComparer.Ordinal));

        using var health = await http.GetAsync("/health");
        health.EnsureSuccessStatusCode();
        Assert.True(management.IsConnected);
        Assert.True((await management.GetBrokerAsync(default)).Ready);
    }

    [Fact]
    public async Task Broker_and_explorer_projects_keep_mcp_dependencies_isolated()
    {
        var root = FindRepositoryRoot();
        string[] projectFiles =
        [
            "src/ServiceBusLite.Broker/ServiceBusLite.Broker.csproj",
            "src/ServiceBusLite.Native/ServiceBusLite.Native.csproj",
            "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj",
            "src/ServiceBusLite.Explorer/ServiceBusLite.Explorer.csproj",
            "src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj"
        ];
        foreach (var relativePath in projectFiles)
        {
            var content = await File.ReadAllTextAsync(Path.Combine(root, relativePath));
            Assert.DoesNotContain("ModelContextProtocol", content, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("ServiceBusLite.Mcp", content, StringComparison.OrdinalIgnoreCase);
        }

        var mcpProject = await File.ReadAllTextAsync(Path.Combine(root, "src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj"));
        Assert.Contains("ModelContextProtocol", mcpProject, StringComparison.Ordinal);
    }

    private static string FindRepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "ServiceBusLite.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new InvalidOperationException("Repository root was not found.");
    }
}
