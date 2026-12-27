using System.Globalization;
using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Native.Administration;
using ServiceBusLite.Native.Clock;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Security;

namespace ServiceBusLite.Native;

public static class Program
{
    private const string FoundationSmokeArgument = "--foundation-smoke";
    private const string ListenerSmokeArgument = "--listener-smoke";

    private static readonly string[] UnsupportedSecurityVariables =
    [
        "SERVICEBUSLITE_IDENTITY_PORT",
        "SERVICEBUSLITE_IDENTITY_HEADER",
        "SERVICEBUSLITE_ADMIN_HTTPS_PEM",
    ];

    public static async Task<int> Main(string[] args)
    {
        if (args.Length > 0 && args[0] == "validate")
        {
            return await ConfigurationValidationCommand.RunAsync(args).ConfigureAwait(false);
        }

        if (args.Length == 1 && args[0] is FoundationSmokeArgument or ListenerSmokeArgument)
        {
            return await RunSmokeAsync(args[0] == ListenerSmokeArgument).ConfigureAwait(false);
        }

        ManualClockCliArgs cli;
        try
        {
            cli = ManualClockEnvironment.ParseArguments(args);
        }
        catch (ManualClockUsageException ex)
        {
            return Fail(ex.Message, 2);
        }

        return await RunBrokerAsync(cli).ConfigureAwait(false);
    }

    private static async Task<int> RunSmokeAsync(bool listen)
    {
        NativeConfiguration configuration;
        LocalSecurityOptions? security;
        try
        {
            configuration = ReadConfiguration();
            security = LocalSecurityLoader.Load(Environment.GetEnvironmentVariable);
        }
        catch (Exception ex)
            when (ex is InvalidOperationException or LocalSecurityConfigurationException)
        {
            return Fail(ex.Message, 1);
        }
        using var credentials = security;
        if (!listen && credentials is not null)
        {
            return Fail("TLS configuration requires --listener-smoke.", 1);
        }

        FoundationDatabase database;
        try
        {
            database = CreateDatabase(configuration.MetadataPath);
        }
        catch (InvalidOperationException ex)
        {
            return Fail(ex.Message, 1);
        }

        using (database)
        {
            try
            {
                FoundationSmoke.Verify(database.Path);
            }
            catch (Exception ex)
                when (ex
                        is InvalidOperationException
                            or ArgumentException
                            or IOException
                            or UnauthorizedAccessException
                            or SqliteException
                )
            {
                return Fail($"Foundation smoke failed: {ex.Message}", 1);
            }
        }

        using var metadata = listen ? new QueueMetadataStore() : null;
        if (metadata is not null)
        {
            metadata.TryAdd(new QueueMetadata("native-smoke", AmqpHost.DefaultQueueXml));
            metadata.TryAdd(
                new QueueMetadata(
                    "disabled",
                    """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Disabled</Status></QueueDescription>"""
                )
            );
        }
        using var listener = listen
            ? new AmqpHost(configuration.AmqpPort, metadata, security: credentials)
            : null;
        if (listener is not null)
        {
            try
            {
                listener.Start();
            }
            catch (Exception ex)
                when (ex
                        is IOException
                            or System.Net.Sockets.SocketException
                            or Microsoft.Azure.Amqp.AmqpException
                )
            {
                return Fail(
                    $"Cannot bind AMQP listener on 127.0.0.1:{configuration.AmqpPort}: {ex.Message}",
                    1
                );
            }
        }

        var builder = WebApplication.CreateSlimBuilder(
            new WebApplicationOptions { ContentRootPath = AppContext.BaseDirectory }
        );
        // Do not inherit additional endpoints or HTTP diagnostics from the environment.
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options =>
            options.Listen(IPAddress.Loopback, configuration.AdminPort)
        );
        await using var health = builder.Build();
        health.MapGet(
            "/health",
            (RequestDelegate)(
                context =>
                {
                    context.Response.ContentType = "application/json";
                    context.Response.Headers.CacheControl = "no-store";
                    return context.Response.WriteAsync(
                        listen ? """{"status":"listener"}""" : """{"status":"foundation"}""",
                        context.RequestAborted
                    );
                }
            )
        );
        try
        {
            await health.StartAsync().ConfigureAwait(false);
        }
        catch (IOException ex)
        {
            return Fail(
                $"Cannot bind HTTP health listener on 127.0.0.1:{configuration.AdminPort}: {ex.Message}",
                1
            );
        }

        Console.WriteLine(
            $"Health: http://127.0.0.1:{configuration.AdminPort}/health. "
                + (
                    listen
                        ? $"AMQP attach checks on 127.0.0.1:{configuration.AmqpPort}."
                        : "Foundation checks only."
                )
        );
        Console.Out.Flush();

        await health.WaitForShutdownAsync().ConfigureAwait(false);
        return 0;
    }

    private static async Task<int> RunBrokerAsync(ManualClockCliArgs cli)
    {
        try
        {
            var amqp = ReadPort("SERVICEBUSLITE_AMQP_PORT", 5672);
            var admin = ReadPort("SERVICEBUSLITE_ADMIN_PORT", 5300);
            var container = ReadFlag("SERVICEBUSLITE_CONTAINER_BIND");
            var alias = Environment.GetEnvironmentVariable("SERVICEBUSLITE_ADMIN_ALIAS");
            if (
                alias is not null
                && (!container || Uri.CheckHostName(alias) != UriHostNameType.Dns)
            )
            {
                return Fail(
                    "SERVICEBUSLITE_ADMIN_ALIAS requires a DNS name and SERVICEBUSLITE_CONTAINER_BIND=true.",
                    1
                );
            }
            if (ReadFlag("SERVICEBUSLITE_UI_ENABLED"))
            {
                return Fail("Run Explorer separately from the headless broker.", 1);
            }
            var webSockets = ReadFlag("SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED");
            var localManagement = ReadFlag("SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED");
            var managementInstance = Environment.GetEnvironmentVariable(
                LocalManagementChannel.InstanceEnvironmentVariable
            );
            if (managementInstance is not null)
            {
                try
                {
                    LocalManagementChannel.ValidateInstance(managementInstance);
                }
                catch (ArgumentException ex)
                {
                    throw new InvalidOperationException(
                        $"Set {LocalManagementChannel.InstanceEnvironmentVariable} to 1-24 ASCII letters, digits, or internal hyphens, or unset it.",
                        ex
                    );
                }
            }
            using var security = LocalSecurityLoader.Load(Environment.GetEnvironmentVariable);
            if (security?.Identity?.Port == amqp || security?.Identity?.Port == admin)
            {
                return Fail(
                    "SERVICEBUSLITE_IDENTITY_PORT must differ from the AMQP and administration ports.",
                    1
                );
            }
            if (amqp == admin)
            {
                return Fail("AMQP, administration and identity ports must be distinct.", 1);
            }
            if (security?.Identity is not null && container)
            {
                return Fail("Synthetic identity requires loopback binding.", 1);
            }
            var sql = SqlOptions.FromEnvironment(Environment.GetEnvironmentVariable);
            var durability = Environment
                .GetEnvironmentVariable("SERVICEBUSLITE_SQLITE_SYNCHRONOUS")
                ?.Trim()
                .ToUpperInvariant() switch
            {
                null or "NORMAL" => SqliteSynchronousMode.Normal,
                "FULL" => SqliteSynchronousMode.Full,
                _ => throw new InvalidOperationException(
                    "SERVICEBUSLITE_SQLITE_SYNCHRONOUS must be NORMAL or FULL."
                ),
            };
            var path = Environment.GetEnvironmentVariable("SERVICEBUSLITE_METADATA_PATH");
            if (path is not null && string.IsNullOrWhiteSpace(path))
            {
                return Fail("Set SERVICEBUSLITE_METADATA_PATH to a SQLite file or unset it.", 1);
            }
            ManualClockOptions? manualClock = ManualClockEnvironment.Load(
                Environment.GetEnvironmentVariable,
                cli,
                path
            );
            TimeProvider clock = manualClock is { } manual
                ? new ManualBrokerClock(manual.InitialTime)
                : TimeProvider.System;
            var watchConfig = ReadFlag("SERVICEBUSLITE_CONFIG_WATCH");
            var editableConfig = ReadFlag("SERVICEBUSLITE_CONFIG_EDITABLE");
            var configPath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONFIG_PATH");
            if (watchConfig && configPath is null)
            {
                return Fail(
                    "SERVICEBUSLITE_CONFIG_WATCH=true requires SERVICEBUSLITE_CONFIG_PATH.",
                    1
                );
            }
            var config = configPath is not null
                ? ConfigJsonParser.Parse(
                    await File.ReadAllTextAsync(configPath).ConfigureAwait(false),
                    sql
                )
                : null;
            // Keep a stable inode across restarts: unlinking on close could let two
            // writers take different locks for the same database.
            using var writerLease = path is null or ":memory:" ? null : AcquireWriterLease(path);
            using var store = new QueueMetadataStore(path, sql, durability);
            store.Clock = clock;
            store.AllowConfigurationEdits = editableConfig;
            if (config is not null)
            {
                store.SeedQueues(config, Console.Error.WriteLine);
            }
            else
            {
                store.TryAdd(new QueueMetadata("orders", AmqpHost.DefaultQueueXml));
            }
            using var telemetry = Diagnostics.NativeTelemetry.StartIfEnabled();
            FaultInjectionOptions? faultInjection = FaultInjectionEnvironment.Load(
                Environment.GetEnvironmentVariable
            );
            using var host = new AmqpHost(
                amqp,
                store,
                container,
                security: security,
                timeProvider: clock,
                faultInjection: faultInjection
            );
            await using var identity = security?.Identity is { } provider
                ? await provider.StartAsync().ConfigureAwait(false)
                : null;
            await using var server = await NativeAdministrationServer
                .StartAsync(
                    store,
                    port: admin,
                    isReady: () => host.IsReady,
                    listenOnAllInterfaces: container,
                    adminAlias: alias,
                    hooks: new NativeAdministrationHooks
                    {
                        MetricsWriter = (context, ct) =>
                            host.DiagnosticsSource.Prometheus.WriteResponseAsync(context, ct),
                        StartOperation = Diagnostics.NativeTelemetry.StartHttpOperation,
                        WebSocketListener = webSockets ? host.Listener : null,
                        Faults = host.Faults,
                    },
                    httpsCertificatePath: Environment.GetEnvironmentVariable(
                        "SERVICEBUSLITE_ADMIN_HTTPS_PEM"
                    )
                )
                .ConfigureAwait(false);
            host.LocalAdministration = container ? null : server.Endpoint;
            host.Start();
            using var configWatcher = watchConfig
                ? new ConfigFileWatcher(
                    configPath!,
                    store,
                    Console.Error.WriteLine,
                    Console.WriteLine
                )
                : null;
            configWatcher?.Start();
            await using var channel = localManagement
                ? await OpenChannelAsync(host, config is not null, managementInstance)
                    .ConfigureAwait(false)
                : null;
            Console.WriteLine(
                $"AMQP ready on {(container ? "0.0.0.0" : "127.0.0.1")}:{amqp}. Administration port: {admin}."
            );
            if (manualClock is not null)
            {
                Console.Error.WriteLine(
                    $"Manual broker clock test mode is ENABLED (initial UTC: {clock.GetUtcNow():O}). "
                        + "Broker time stays frozen until advanced explicitly; transport timeouts still use real time."
                );
                if (!localManagement)
                {
                    Console.Error.WriteLine(
                        "Set SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true to advance manual broker time through Explorer or the local management channel."
                    );
                }
            }
            Console.Error.WriteLine(
                host.IsSasValidationEnabled || identity is not null
                    ? "AMQP authorization enabled. Administration remains unauthenticated."
                    : "Development credentials are accepted without validation. Use synthetic data only."
            );
            await server.WaitForShutdownAsync().ConfigureAwait(false);
            return 0;
        }
        catch (Exception ex)
            when (ex is LocalSecurityConfigurationException or InvalidOperationException)
        {
            return Fail(ex.Message, 1);
        }
        catch (SqliteException ex)
        {
            return Fail(
                $"SQLite error {ex.SqliteErrorCode}. Check SERVICEBUSLITE_METADATA_PATH.",
                1
            );
        }
        catch (Exception ex)
            when (ex
                    is IOException
                        or UnauthorizedAccessException
                        or ConfigurationParseException
                        or ArgumentException
                        or NotSupportedException
                        or System.Net.Sockets.SocketException
                        or Microsoft.Azure.Amqp.AmqpException
            )
        {
            return Fail(
                "Failed to start the broker. Check listener ports, configuration, certificates and file access.",
                1
            );
        }
    }

    private static FileStream AcquireWriterLease(string path)
    {
        try
        {
            return new FileStream(
                path + ".lock",
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.None
            );
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new InvalidOperationException(
                "SQLite error: cannot acquire exclusive storage access. Check SERVICEBUSLITE_METADATA_PATH permissions and other running brokers.",
                ex
            );
        }
    }

    private static Task<LocalManagementServer> OpenChannelAsync(
        AmqpHost host,
        bool configured,
        string? instance
    )
    {
        var reader = (NativeReader)host.CreateManagementReader(configured);
        return LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = reader,
                Sender = reader,
                Redrive = reader,
                RoutingPreview = reader,
                Receiver = reader,
                Removal = reader,
                EntityManager = new EntityManager(host.Store),
                RuleManager = new RuleManager(host.Store),
                ConfigurationPreview = new ConfigurationPreview(host.Store),
                MetricReader = reader,
                ActivityReader = reader,
                ActivityCapture = reader,
                SnapshotManager = reader,
                FaultManager = host.Faults,
                ClockManager = host.ClockManager,
            }
        );
    }

    private static bool ReadFlag(string name) =>
        Environment.GetEnvironmentVariable(name) is { } value
        && (
            bool.TryParse(value, out var enabled)
                ? enabled
                : throw new InvalidOperationException($"Set {name} to true or false.")
        );

    private static NativeConfiguration ReadConfiguration()
    {
        int amqpPort = ReadPort("SERVICEBUSLITE_AMQP_PORT", 5672);
        int adminPort = ReadPort("SERVICEBUSLITE_ADMIN_PORT", 5300);
        if (amqpPort == adminPort)
        {
            throw new InvalidOperationException(
                "SERVICEBUSLITE_AMQP_PORT and SERVICEBUSLITE_ADMIN_PORT must be different."
            );
        }

        foreach (string name in UnsupportedSecurityVariables)
        {
            if (Environment.GetEnvironmentVariable(name) is not null)
            {
                throw new InvalidOperationException(
                    $"{name} is not supported by the loopback foundation smoke."
                );
            }
        }

        if (
            Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONTAINER_BIND") is { } containerBind
        )
        {
            if (!bool.TryParse(containerBind, out bool listenOnAllInterfaces))
            {
                throw new InvalidOperationException(
                    "Set SERVICEBUSLITE_CONTAINER_BIND to false or unset it."
                );
            }

            if (listenOnAllInterfaces)
            {
                throw new InvalidOperationException(
                    "SERVICEBUSLITE_CONTAINER_BIND=true is not supported; the foundation smoke is loopback only."
                );
            }
        }

        RejectUnsupported("SERVICEBUSLITE_ADMIN_ALIAS", "loopback-only administration");
        RejectUnsupported("SERVICEBUSLITE_CONFIG_PATH", "configuration seeding");
        RejectUnsupported(ManualClockEnvironment.EnabledVariable, "manual broker clock");
        RejectUnsupported(ManualClockEnvironment.InitialTimeVariable, "manual broker clock");
        if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_UI_ENABLED") is { } uiEnabled)
        {
            if (!bool.TryParse(uiEnabled, out bool enabled))
            {
                throw new InvalidOperationException(
                    "Set SERVICEBUSLITE_UI_ENABLED to false or unset it."
                );
            }

            if (enabled)
            {
                throw new InvalidOperationException(
                    "SERVICEBUSLITE_UI_ENABLED=true is not supported; the native foundation smoke is headless."
                );
            }
        }

        string? metadataPath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_METADATA_PATH");
        if (metadataPath is not null && string.IsNullOrWhiteSpace(metadataPath))
        {
            throw new InvalidOperationException(
                "Set SERVICEBUSLITE_METADATA_PATH to a SQLite file or unset it."
            );
        }

        return new NativeConfiguration(adminPort, amqpPort, metadataPath);
    }

    private static int ReadPort(string name, int fallback)
    {
        string? raw = Environment.GetEnvironmentVariable(name);
        if (raw is null)
        {
            return fallback;
        }

        if (
            !ushort.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out ushort port)
            || port == 0
        )
        {
            throw new InvalidOperationException($"{name} must be an integer from 1 to 65535.");
        }

        return port;
    }

    private static void RejectUnsupported(string name, string feature)
    {
        if (Environment.GetEnvironmentVariable(name) is not null)
        {
            throw new InvalidOperationException(
                $"{name} is not supported by the {feature} foundation smoke."
            );
        }
    }

    private static FoundationDatabase CreateDatabase(string? configuredPath)
    {
        try
        {
            return FoundationDatabase.Create(configuredPath);
        }
        catch (Exception ex)
            when (ex
                    is ArgumentException
                        or IOException
                        or UnauthorizedAccessException
                        or NotSupportedException
            )
        {
            throw new InvalidOperationException(
                "Set SERVICEBUSLITE_METADATA_PATH to a writable SQLite file in an existing writable directory, or unset it.",
                ex
            );
        }
    }

    private static int Fail(string message, int exitCode)
    {
        Console.Error.WriteLine($"ServiceBusLite.Native: {message}");
        return exitCode;
    }
}

internal sealed record NativeConfiguration(int AdminPort, int AmqpPort, string? MetadataPath);
