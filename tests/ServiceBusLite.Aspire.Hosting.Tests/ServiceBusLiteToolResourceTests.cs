using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public partial class ServiceBusLiteToolResourceTests
{
    private static string? Feed =>
        Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_TOOL_FEED");

    [Fact]
    public void Publish_and_missing_package_fail_before_registration()
    {
        var publish = DistributedApplication.CreateBuilder(["--AppHost:Operation=publish"]);
        Assert.Throws<InvalidOperationException>(() => publish.AddServiceBusLiteTool("bus", "."));
        var builder = DistributedApplication.CreateBuilder();
        Assert.Throws<ArgumentException>(() => builder.AddServiceBusLiteTool("bus", " "));
        using var empty = builder.FileSystemService.TempDirectory.CreateTempSubdirectory();
        var error = Assert.Throws<FileNotFoundException>(() =>
            builder.AddServiceBusLiteTool("bus", empty.Path)
        );
        Assert.Contains("ServiceBusLite.0.2.0-preview.3.nupkg", error.FileName);
        Assert.DoesNotContain(builder.Resources, r => r is ServiceBusLiteToolResource);
    }

    [Fact]
    public async Task Tool_isolates_cli_and_packages_but_leaves_host_temp_on_unix()
    {
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging");
        var path = Path.Combine(builder.AppHostDirectory, "isolated-run");
        ServiceBusLiteToolResourceBuilderExtensions.ApplyToolEnvironment(bus, path);
        Allocate(bus.Resource.AmqpEndpoint, 32174);
        Allocate(bus.Resource.HttpEndpoint, 32175);

        Assert.Equal(path, bus.Resource.WorkingDirectory);
        var env = await EnvironmentFor(bus.Resource);
        Assert.Equal(path, env["DOTNET_CLI_HOME"]);
        Assert.Equal(Path.Combine(path, "packages"), env["NUGET_PACKAGES"]);
        if (OperatingSystem.IsWindows())
        {
            Assert.Equal(path, env["TEMP"]);
            Assert.Equal(path, env["TMP"]);
            Assert.Equal(path, env["TMPDIR"]);
        }
        else
        {
            // Named pipes are Unix domain sockets bound under "<TMPDIR>/CoreFxPipe_<pipeName>".
            // Redirecting the temp root would push the macOS socket past sockaddr_un.sun_path
            // (104 bytes) and would hide the pipe from host clients such as the Explorer.
            Assert.False(env.ContainsKey("TEMP"));
            Assert.False(env.ContainsKey("TMP"));
            Assert.False(env.ContainsKey("TMPDIR"));
        }
    }

    [Fact]
    public async Task Tool_uses_only_the_pinned_local_package_and_dynamic_direct_ports()
    {
        var builder = CreateBuilder();
        using var feed = builder.FileSystemService.TempDirectory.CreateTempSubdirectory(
            "local feed "
        );
        File.WriteAllText(Path.Combine(feed.Path, "ServiceBusLite.0.2.0-preview.3.nupkg"), "");
        var bus = builder.AddServiceBusLiteTool("messaging", feed.Path).Resource;
        Assert.Equal("dotnet", bus.Command);
        var config = await ExecutionConfigurationBuilder
            .Create(bus)
            .WithArgumentsConfig()
            .BuildAsync(
                new(DistributedApplicationOperation.Run),
                NullLogger.Instance,
                CancellationToken.None
            );
        Assert.Null(config.Exception);
        Assert.Equal(
            ["tool", "exec", "--yes", "--source", feed.Path, "ServiceBusLite@0.2.0-preview.3"],
            config.Arguments.Select(a => a.Value)
        );
        Assert.Single(bus.Annotations.OfType<HealthCheckAnnotation>());
        Assert.Single(bus.Annotations.OfType<ResourceIconAnnotation>(), icon =>
            icon.IconName == "MailMultiple"
        );
        Assert.Single(bus.Annotations, a =>
            a.GetType().Name == "ResourceTypeDisplayNameAnnotation"
        );
        foreach (var endpoint in new[] { bus.AmqpEndpoint, bus.HttpEndpoint })
        {
            Assert.Null(endpoint.EndpointAnnotation.Port);
            Assert.Null(endpoint.TargetPort);
            Assert.False(endpoint.EndpointAnnotation.IsProxied);
        }
    }

    [Fact]
    public async Task Tool_without_package_source_omits_source_flag_and_resolves_dashboard_health_link()
    {
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging");
        var config = await ExecutionConfigurationBuilder
            .Create(bus.Resource)
            .WithArgumentsConfig()
            .BuildAsync(
                new(DistributedApplicationOperation.Run),
                NullLogger.Instance,
                CancellationToken.None
            );
        Assert.Null(config.Exception);
        Assert.Equal(
            ["tool", "exec", "--yes", "ServiceBusLite@0.2.0-preview.3"],
            config.Arguments.Select(a => a.Value)
        );

        var http = bus.Resource.HttpEndpoint.EndpointAnnotation;
        http.AllocatedEndpoint = new(http, "localhost", 32170);
        List<ResourceUrlAnnotation> urls =
        [
            new() { Endpoint = bus.Resource.HttpEndpoint, Url = bus.Resource.HttpEndpoint.Url },
        ];
        var urlContext = new ResourceUrlsCallbackContext(
            builder.ExecutionContext,
            bus.Resource,
            urls,
            CancellationToken.None
        );
        foreach (var callback in bus.Resource.Annotations.OfType<ResourceUrlsCallbackAnnotation>())
        {
            await callback.Callback(urlContext);
        }

        Assert.Equal(
            "http://localhost:32170/health",
            Assert.Single(urls, url => url.DisplayText == "Health").Url
        );
    }

    [Fact]
    public async Task Tool_parity_extensions_configure_diagnostics_logs_data_path_and_config_file()
    {
        var builder = DistributedApplication.CreateBuilder(
            new DistributedApplicationOptions
            {
                DisableDashboard = true,
                Args = ["--ASPIRE_DASHBOARD_OTLP_ENDPOINT_URL=http://collector.test:4317"],
            }
        );
        var configPath = typeof(ServiceBusLiteToolResourceTests).Assembly.Location;
        var relativeConfig = Path.GetRelativePath(builder.AppHostDirectory, configPath);

        var bus = builder
            .AddServiceBusLiteTool("messaging")
            .WithDiagnostics()
            .WithOperationLogs()
            .WithDataPath("data/tool-broker.db")
            .WithConfigFile(relativeConfig);
        Allocate(bus.Resource.AmqpEndpoint, 32171);
        Allocate(bus.Resource.HttpEndpoint, 32172);

        var env = await EnvironmentFor(bus.Resource);
        Assert.Equal("true", env["SERVICEBUSLITE_OTEL_ENABLED"]);
        Assert.Equal("true", env["SERVICEBUSLITE_OPERATION_LOGS"]);
        Assert.Equal(
            Path.GetFullPath("data/tool-broker.db", builder.AppHostDirectory),
            env["SERVICEBUSLITE_METADATA_PATH"]
        );
        Assert.Equal(configPath, env["SERVICEBUSLITE_CONFIG_PATH"]);
        Assert.Single(bus.Resource.Annotations.OfType<OtlpExporterAnnotation>());

        bus.WithOperationLogs(false);
        Assert.Equal(
            "false",
            (await EnvironmentFor(bus.Resource))["SERVICEBUSLITE_OPERATION_LOGS"]
        );

        Assert.Throws<InvalidOperationException>(() => bus.AddQueue("orders"));
        Assert.Throws<InvalidOperationException>(() => bus.AddTopic("events"));
        Assert.Throws<InvalidOperationException>(() => bus.WithConfigFile(relativeConfig));
        Assert.Throws<FileNotFoundException>(() =>
            builder.AddServiceBusLiteTool("other").WithConfigFile("missing.json")
        );
        Assert.Throws<ArgumentException>(() =>
            builder.AddServiceBusLiteTool("badpath").WithDataPath(" ")
        );

        var fluent = builder.AddServiceBusLiteTool("fluent");
        fluent.AddQueue("orders");
        Assert.Throws<InvalidOperationException>(() => fluent.WithConfigFile(relativeConfig));
    }

    [Theory]
    [InlineData(
        "Explorer/ServiceBusLite.Explorer.Host.csproj",
        "dotnet",
        new[] { "run", "--no-launch-profile", "--project" }
    )]
    [InlineData("Explorer/ServiceBusLite.Explorer.Host.dll", "dotnet", new string[0])]
    [InlineData("Explorer/servicebus-lite-explorer", null, new string[0])]
    public async Task Tool_WithManagementUi_configures_instance_id_and_companion_explorer(
        string explorerInput,
        string? expectedCommand,
        string[] expectedPrefixArgs
    )
    {
        var builder = CreateBuilder();
        var bus = builder
            .AddServiceBusLiteTool("messaging")
            .WithManagementUi(enabled: true, explorerHostProjectOrExecutable: explorerInput);
        var explorer = Assert.Single(builder.Resources.OfType<ServiceBusLiteExplorerResource>());
        Allocate(bus.Resource.AmqpEndpoint, 32179);
        Allocate(bus.Resource.HttpEndpoint, 32181);
        Allocate(explorer.HttpEndpoint, 32180);

        var busEnv = await EnvironmentFor(bus.Resource);
        Assert.Equal("true", busEnv["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"]);
        var instanceId = busEnv["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"];
        Assert.Matches(ValidInstanceIdRegex(), instanceId);
        Assert.Equal(24, instanceId.Length);

        Assert.Equal("messaging-explorer", explorer.Name);
        var fullInput = Path.GetFullPath(explorerInput, builder.AppHostDirectory);
        Assert.Equal(expectedCommand ?? fullInput, explorer.Command);
        var argsResult = await ExecutionConfigurationBuilder
            .Create(explorer)
            .WithArgumentsConfig()
            .BuildAsync(
                new(DistributedApplicationOperation.Run),
                NullLogger.Instance,
                CancellationToken.None
            );
        Assert.Null(argsResult.Exception);
        string[] expectedArgs =
            explorerInput.EndsWith(".csproj", StringComparison.Ordinal)
            || explorerInput.EndsWith(".dll", StringComparison.Ordinal)
                ? [.. expectedPrefixArgs, fullInput]
                : [];
        Assert.Equal(expectedArgs, argsResult.Arguments.Select(a => a.Value));

        var parent = Assert.Single(
            explorer.Annotations.OfType<ResourceRelationshipAnnotation>(),
            r => r.Type == "Parent"
        );
        Assert.Same(bus.Resource, parent.Resource);
        var wait = Assert.Single(explorer.Annotations.OfType<WaitAnnotation>());
        Assert.Same(bus.Resource, wait.Resource);
        Assert.Single(explorer.Annotations.OfType<HealthCheckAnnotation>());
        Assert.False(explorer.HttpEndpoint.EndpointAnnotation.IsProxied);

        var explorerEnv = await EnvironmentFor(explorer);
        Assert.Equal(instanceId, explorerEnv["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"]);
        Assert.Equal("true", explorerEnv["SERVICEBUSLITE_EXPLORER_WAIT_FOR_MANAGEMENT"]);
        Assert.Equal("http://localhost:32180", explorerEnv["SERVICEBUSLITE_EXPLORER_ORIGIN"]);

        var explorerUrls = await ResolveUrls(builder, explorer, explorer.HttpEndpoint);
        Assert.Equal(
            "http://localhost:32180/$explorer/",
            Assert.Single(explorerUrls, u => u.DisplayText == "Explorer").Url
        );

        var busUrls = await ResolveUrls(builder, bus.Resource, bus.Resource.HttpEndpoint);
        Assert.Equal(
            "http://localhost:32181/health",
            Assert.Single(busUrls, u => u.DisplayText == "Health").Url
        );
        Assert.Equal(
            "http://localhost:32180/$explorer/",
            Assert.Single(busUrls, u => u.DisplayText == "Explorer").Url
        );
        Assert.Single(bus.Resource.Annotations.OfType<ResourceIconAnnotation>());

        var disabledBuilder = CreateBuilder();
        var disabled = disabledBuilder
            .AddServiceBusLiteTool("messaging")
            .WithManagementUi(true)
            .WithManagementUi(false);
        Allocate(disabled.Resource.AmqpEndpoint, 32182);
        Allocate(disabled.Resource.HttpEndpoint, 32183);
        var disabledEnv = await EnvironmentFor(disabled.Resource);
        Assert.Equal("false", disabledEnv["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"]);
        Assert.False(disabledEnv.ContainsKey("SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"));
    }

    [Fact]
    public async Task Independent_apphosts_use_distinct_management_instances()
    {
        var first = CreateBuilder().AddServiceBusLiteTool("messaging").WithManagementUi();
        var second = CreateBuilder().AddServiceBusLiteTool("messaging").WithManagementUi();
        Allocate(first.Resource.AmqpEndpoint, 32201);
        Allocate(first.Resource.HttpEndpoint, 32202);
        Allocate(second.Resource.AmqpEndpoint, 32203);
        Allocate(second.Resource.HttpEndpoint, 32204);
        var firstEnv = await EnvironmentFor(first.Resource);
        var secondEnv = await EnvironmentFor(second.Resource);
        Assert.NotEqual(
            firstEnv["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"],
            secondEnv["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"]
        );
    }

    [LocalToolFact]
    public async Task Container_consumers_are_rejected_before_launch()
    {
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!);
        builder.AddContainer("worker", "worker").WithReference(bus);
        await using var app = builder.Build();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => app.StartAsync());
        Assert.Contains("loopback-only", error.Message);
    }

    [LocalToolFact]
    public async Task AppHosts_isolate_ports_and_storage_and_restart_the_packed_tool()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!);
        var consumer = builder
            .AddExecutable("consumer", "dotnet", ".", "--version")
            .WithReference(bus)
            .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
        var secondBuilder = CreateBuilder();
        var second = secondBuilder.AddServiceBusLiteTool("messaging", Feed!);
        int[] ports;
        await using (var app = builder.Build())
        await using (var other = secondBuilder.Build())
        {
            await Task.WhenAll(app.StartAsync(ct), other.StartAsync(ct));
            await Task.WhenAll(Healthy(app), Healthy(other));
            await app.ResourceNotifications.WaitForResourceAsync(
                "consumer",
                KnownResourceStates.Finished,
                ct
            );
            Assert.NotEqual(bus.Resource.WorkingDirectory, second.Resource.WorkingDirectory);
            ports =
            [
                bus.Resource.AmqpEndpoint.Port,
                bus.Resource.HttpEndpoint.Port,
                second.Resource.AmqpEndpoint.Port,
                second.Resource.HttpEndpoint.Port,
            ];
            Assert.Equal(4, ports.Distinct().Count());
            var listeners = IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners();
            foreach (var port in ports)
            {
                Assert.Equal(
                    IPAddress.Loopback,
                    Assert.Single(listeners, ep => ep.Port == port).Address
                );
            }

            var config = await ExecutionConfigurationBuilder
                .Create(consumer.Resource)
                .WithEnvironmentVariablesConfig()
                .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, ct);
            Assert.Null(config.Exception);
            var env = config.EnvironmentVariables.ToDictionary();
            var connection = env["ConnectionStrings__messaging"];
            Assert.Equal(env["MESSAGING_CONNECTION_STRING"], connection);
            var admin = new ServiceBusAdministrationClient(
                env["MESSAGING_ADMIN_CONNECTION_STRING"]
            );
            const string queue = "smoke";
            await admin.CreateQueueAsync(queue, ct);
            var otherAdmin = new ServiceBusAdministrationClient(
                await second.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct)
            );
            Assert.False((await otherAdmin.QueueExistsAsync(queue, ct)).Value);
            await using (var client = new ServiceBusClient(connection))
            {
                await using var sender = client.CreateSender(queue);
                await sender.SendMessageAsync(new ServiceBusMessage("order"), ct);
            }

            var stop = await app.ResourceCommands.ExecuteCommandAsync(
                "messaging",
                KnownResourceCommands.StopCommand,
                ct
            );
            Assert.True(stop.Success, stop.Message);
            await app.ResourceNotifications.WaitForResourceAsync(
                "messaging",
                KnownResourceStates.TerminalStates,
                ct
            );
            var start = await app.ResourceCommands.ExecuteCommandAsync(
                "messaging",
                KnownResourceCommands.StartCommand,
                ct
            );
            Assert.True(start.Success, start.Message);
            await Healthy(app);
            await using var restarted = new ServiceBusClient(connection);
            await using var receiver = restarted.CreateReceiver(queue);
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
            Assert.NotNull(message);
            Assert.Equal("order", message.Body.ToString());
            await receiver.CompleteMessageAsync(message, ct);
            await Task.WhenAll(app.StopAsync(ct), other.StopAsync(ct));
        }
        Assert.False(Directory.Exists(bus.Resource.WorkingDirectory));
        Assert.False(Directory.Exists(second.Resource.WorkingDirectory));
        Assert.DoesNotContain(
            IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners(),
            ep => ports.Contains(ep.Port)
        );

        Task Healthy(DistributedApplication app) =>
            app.ResourceNotifications.WaitForResourceHealthyAsync(
                "messaging",
                WaitBehavior.StopOnResourceUnavailable,
                ct
            );
    }

    [UnixLocalToolFact]
    public async Task Management_ui_pipe_is_reachable_from_the_host_on_unix()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!).WithManagementUi(enabled: true);
        await using var app = builder.Build();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(
            "messaging",
            WaitBehavior.StopOnResourceUnavailable,
            ct
        );

        var env = await EnvironmentFor(bus.Resource);
        Assert.Equal("true", env["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"]);
        var instanceId = env["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"];
        Assert.Matches(ValidInstanceIdRegex(), instanceId);

        var descriptorPath = LocalManagementChannel.GetDescriptorPath(instanceId);
        using (var wait = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            wait.CancelAfter(TimeSpan.FromSeconds(30));
            while (!File.Exists(descriptorPath))
            {
                await Task.Delay(100, wait.Token);
            }
        }

        await using var client = await LocalManagementClient.ConnectAsync(
            new LocalManagementClientOptions { Instance = instanceId },
            ct
        );
        Assert.True(client.IsConnected);
        var broker = await client.GetBrokerAsync(ct);
        Assert.True(broker.Ready);
        Assert.Equal("SQLite", broker.StorageMode);
        var entities = await client.ListEntitiesAsync(
            new EntityQuery(EntityKind.Queue, Limit: 100),
            ct
        );
        Assert.Contains(entities.Items, entity => entity.Id.Name == "orders");
    }

    [LocalToolFact]
    public async Task Missing_sdk_reports_the_required_version_and_blocks_the_consumer()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = deadline.Token;
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!).WithExplicitStart();
        builder
            .AddExecutable("consumer", "dotnet", ".", "--version")
            .WithReference(bus)
            .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
        await using var app = builder.Build();
        var startup = app.StartAsync(ct);
        try
        {
            await app.ResourceNotifications.WaitForResourceAsync(
                "consumer",
                KnownResourceStates.Waiting,
                ct
            );
            // Search only this launcher's working directory, which contains no SDK.
            var path = Path.Combine(bus.Resource.WorkingDirectory, "global.json");
            var config = JsonNode.Parse(File.ReadAllText(path))!;
            Assert.False(config["sdk"]!["allowPrerelease"]!.GetValue<bool>());
            config["sdk"]!["paths"] = new JsonArray(".");
            File.WriteAllText(path, config.ToJsonString());

            var start = await app.ResourceCommands.ExecuteCommandAsync(
                "messaging",
                KnownResourceCommands.StartCommand,
                ct
            );
            Assert.True(start.Success, start.Message);
            await Assert.ThrowsAsync<DistributedApplicationException>(() =>
                app.ResourceNotifications.WaitForResourceHealthyAsync(
                    "messaging",
                    WaitBehavior.StopOnResourceUnavailable,
                    ct
                )
            );
            var logs = app.Services.GetRequiredService<ResourceLoggerService>();
            var lines = await logs.GetAllAsync(bus.Resource).ToListAsync(ct);
            var output = string.Join(
                '\n',
                lines.SelectMany(batch => batch).Select(line => line.Content)
            );
            Assert.Contains("11.0.100", output);
            Assert.Contains("aka.ms/dotnet/sdk-not-found", output);
            Assert.True(app.ResourceNotifications.TryGetCurrentState("consumer", out var consumer));
            // A very fast exit can be observed before Running, failing the dependency immediately.
            if (consumer.Snapshot.State?.Text == KnownResourceStates.Waiting)
            {
                Assert.False(startup.IsCompleted);
            }
            else
            {
                Assert.Equal(KnownResourceStates.FailedToStart, consumer.Snapshot.State?.Text);
            }
        }
        finally
        {
            await deadline.CancelAsync();
            try
            {
                await startup;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
            await app.StopAsync();
        }
    }

    [LocalToolFact]
    public async Task Occupied_port_fails_readiness()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        using var occupied = new TcpListener(IPAddress.Loopback, 0);
        occupied.Start();
        var builder = CreateBuilder();
        builder
            .AddServiceBusLiteTool("messaging", Feed!)
            .WithEndpoint("amqp", e => e.Port = ((IPEndPoint)occupied.LocalEndpoint).Port);
        await using var app = builder.Build();
        await app.StartAsync(deadline.Token);
        await Assert.ThrowsAsync<DistributedApplicationException>(() =>
            app.ResourceNotifications.WaitForResourceHealthyAsync(
                "messaging",
                WaitBehavior.StopOnResourceUnavailable,
                deadline.Token
            )
        );
        await app.StopAsync(deadline.Token);
    }

    private static void Allocate(EndpointReference reference, int port)
    {
        var endpoint = reference.EndpointAnnotation;
        var portText = port.ToString(System.Globalization.CultureInfo.InvariantCulture);
        endpoint.AllocatedEndpoint = new(endpoint, "localhost", port, portText);
        endpoint.AllAllocatedEndpoints.AddOrUpdateAllocatedEndpoint(
            KnownNetworkIdentifiers.LocalhostNetwork,
            new(
                endpoint,
                "localhost",
                port,
                EndpointBindingMode.SingleAddress,
                portText,
                KnownNetworkIdentifiers.LocalhostNetwork
            )
        );
    }

    private static async Task<IReadOnlyDictionary<string, string>> EnvironmentFor(
        IResource resource
    )
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var result = await ExecutionConfigurationBuilder
            .Create(resource)
            .WithEnvironmentVariablesConfig()
            .BuildAsync(
                new(DistributedApplicationOperation.Run),
                NullLogger.Instance,
                deadline.Token
            );
        Assert.Null(result.Exception);
        return result.EnvironmentVariables.ToDictionary();
    }

    private static async Task<List<ResourceUrlAnnotation>> ResolveUrls(
        IDistributedApplicationBuilder builder,
        IResource resource,
        EndpointReference endpoint
    )
    {
        List<ResourceUrlAnnotation> urls = [new() { Endpoint = endpoint, Url = endpoint.Url }];
        var context = new ResourceUrlsCallbackContext(
            builder.ExecutionContext,
            resource,
            urls,
            CancellationToken.None
        );
        foreach (var callback in resource.Annotations.OfType<ResourceUrlsCallbackAnnotation>())
        {
            await callback.Callback(context);
        }

        return urls;
    }

    private static IDistributedApplicationBuilder CreateBuilder() =>
        DistributedApplication.CreateBuilder(
            new DistributedApplicationOptions { DisableDashboard = true }
        );

    [GeneratedRegex("^sbl-[a-z0-9]{20}$")]
    private static partial Regex ValidInstanceIdRegex();

    private sealed class LocalToolFactAttribute : FactAttribute
    {
        public LocalToolFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Feed))
            {
                Skip =
                    "Set SERVICEBUSLITE_TEST_TOOL_FEED to a local folder containing the packed ServiceBusLite tool.";
            }
        }
    }

    private sealed class UnixLocalToolFactAttribute : FactAttribute
    {
        public UnixLocalToolFactAttribute()
        {
            if (OperatingSystem.IsWindows())
            {
                Skip = "The local management channel is a Unix domain socket on macOS and Linux.";
            }
            else if (string.IsNullOrWhiteSpace(Feed))
            {
                Skip =
                    "Set SERVICEBUSLITE_TEST_TOOL_FEED to a local folder containing the packed ServiceBusLite tool.";
            }
        }
    }
}
