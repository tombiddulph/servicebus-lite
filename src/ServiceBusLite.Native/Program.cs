using System.Globalization;
using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native;

internal static class Program
{
    private const string FoundationSmokeArgument = "--foundation-smoke";
    private const string ListenerSmokeArgument = "--listener-smoke";

    private static readonly string[] UnsupportedSecurityVariables =
    [
        "SERVICEBUSLITE_TLS_CERT_PATH",
        "SERVICEBUSLITE_TLS_KEY_PATH",
        "SERVICEBUSLITE_TLS_KEY_PASSWORD",
        "SERVICEBUSLITE_SAS_POLICIES_PATH",
        "SERVICEBUSLITE_SAS_NAMESPACE_HOST",
        "SERVICEBUSLITE_IDENTITY_PORT",
        "SERVICEBUSLITE_IDENTITY_HEADER",
        "SERVICEBUSLITE_ADMIN_HTTPS_PEM",
    ];

    public static async Task<int> Main(string[] args)
    {
        if (args.Length != 1 || args[0] is not (FoundationSmokeArgument or ListenerSmokeArgument))
        {
            return Fail($"Usage: ServiceBusLite.Native {FoundationSmokeArgument} | {ListenerSmokeArgument}", 2);
        }
        var listen = args[0] == ListenerSmokeArgument;

        NativeConfiguration configuration;
        try
        {
            configuration = ReadConfiguration();
        }
        catch (InvalidOperationException ex)
        {
            return Fail(ex.Message, 1);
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
            catch (Exception ex) when (ex is InvalidOperationException or ArgumentException or IOException or UnauthorizedAccessException or SqliteException)
            {
                return Fail($"Foundation smoke failed: {ex.Message}", 1);
            }
        }

        using var active = listen ? new MessageQueue("native-smoke") : null;
        using var disabled = listen ? new MessageQueue("disabled", new QueueOptions { Status = MessagingStatus.Disabled }) : null;
        var registry = new NativeEntityRegistry();
        // Configuration validation above rejects all secured and non-loopback settings.
        using var cbs = listen ? NativeCbsEndpoint.CreateUnsecuredLoopback() : null;
        using var listener = listen ? new NativeListener(new NativeListenerOptions { Port = configuration.AmqpPort },
            registry, new NativeListenerHooks { Delivery = new AttachOnlyDelivery(), Cbs = cbs }) : null;
        if (listener is not null)
        {
            registry.Register(active!.Name, active);
            registry.Register(disabled!.Name, disabled);
            try
            {
                listener.Start();
            }
            catch (Exception ex) when (ex is IOException or System.Net.Sockets.SocketException or Microsoft.Azure.Amqp.AmqpException)
            {
                return Fail($"Cannot bind AMQP listener on 127.0.0.1:{configuration.AmqpPort}: {ex.Message}", 1);
            }
        }

        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions
        {
            ContentRootPath = AppContext.BaseDirectory
        });
        // Do not inherit additional endpoints or HTTP diagnostics from the environment.
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, configuration.AdminPort));
        await using var health = builder.Build();
        health.MapGet("/health", (RequestDelegate)(context =>
        {
            context.Response.ContentType = "application/json";
            context.Response.Headers.CacheControl = "no-store";
            return context.Response.WriteAsync(listen ? """{"status":"listener"}""" : """{"status":"foundation"}""",
                context.RequestAborted);
        }));
        try
        {
            await health.StartAsync().ConfigureAwait(false);
        }
        catch (IOException ex)
        {
            return Fail($"Cannot bind HTTP health listener on 127.0.0.1:{configuration.AdminPort}: {ex.Message}", 1);
        }

        Console.WriteLine($"Health: http://127.0.0.1:{configuration.AdminPort}/health. " +
            (listen ? $"AMQP attach checks on 127.0.0.1:{configuration.AmqpPort}." : "Foundation checks only."));
        Console.Out.Flush();

        await health.WaitForShutdownAsync().ConfigureAwait(false);
        return 0;
    }

    private sealed class AttachOnlyDelivery : NativeDeliveryHook
    {
        public override ValueTask<NativeInboundResult> OnInboundMessageAsync(NativeLinkHandle link,
            Microsoft.Azure.Amqp.AmqpMessage message, CancellationToken cancellationToken) =>
            ValueTask.FromResult(NativeInboundResult.Reject(new Microsoft.Azure.Amqp.AmqpException(
                Microsoft.Azure.Amqp.AmqpErrorCode.NotImplemented, "Queue delivery is not enabled.")));

        public override void OnLinkClosed(NativeLinkHandle link, Exception? error) { }
    }

    private static NativeConfiguration ReadConfiguration()
    {
        int amqpPort = ReadPort("SERVICEBUSLITE_AMQP_PORT", 5672);
        int adminPort = ReadPort("SERVICEBUSLITE_ADMIN_PORT", 5300);
        if (amqpPort == adminPort)
        {
            throw new InvalidOperationException("SERVICEBUSLITE_AMQP_PORT and SERVICEBUSLITE_ADMIN_PORT must be different.");
        }

        foreach (string name in UnsupportedSecurityVariables)
        {
            if (Environment.GetEnvironmentVariable(name) is not null)
            {
                throw new InvalidOperationException($"{name} is not supported by the loopback foundation smoke.");
            }
        }

        if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONTAINER_BIND") is { } containerBind)
        {
            if (!bool.TryParse(containerBind, out bool listenOnAllInterfaces))
            {
                throw new InvalidOperationException("Set SERVICEBUSLITE_CONTAINER_BIND to false or unset it.");
            }

            if (listenOnAllInterfaces)
            {
                throw new InvalidOperationException("SERVICEBUSLITE_CONTAINER_BIND=true is not supported; the foundation smoke is loopback only.");
            }
        }

        RejectUnsupported("SERVICEBUSLITE_ADMIN_ALIAS", "loopback-only administration");
        RejectUnsupported("SERVICEBUSLITE_CONFIG_PATH", "configuration seeding");
        if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_UI_ENABLED") is { } uiEnabled)
        {
            if (!bool.TryParse(uiEnabled, out bool enabled))
            {
                throw new InvalidOperationException("Set SERVICEBUSLITE_UI_ENABLED to false or unset it.");
            }

            if (enabled)
            {
                throw new InvalidOperationException("SERVICEBUSLITE_UI_ENABLED=true is not supported; the native foundation smoke is headless.");
            }
        }

        string? metadataPath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_METADATA_PATH");
        if (metadataPath is not null && string.IsNullOrWhiteSpace(metadataPath))
        {
            throw new InvalidOperationException("Set SERVICEBUSLITE_METADATA_PATH to a SQLite file or unset it.");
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

        if (!ushort.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out ushort port) || port == 0)
        {
            throw new InvalidOperationException($"{name} must be an integer from 1 to 65535.");
        }

        return port;
    }

    private static void RejectUnsupported(string name, string feature)
    {
        if (Environment.GetEnvironmentVariable(name) is not null)
        {
            throw new InvalidOperationException($"{name} is not supported by the {feature} foundation smoke.");
        }
    }

    private static FoundationDatabase CreateDatabase(string? configuredPath)
    {
        try
        {
            return FoundationDatabase.Create(configuredPath);
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException or NotSupportedException)
        {
            throw new InvalidOperationException(
                "Set SERVICEBUSLITE_METADATA_PATH to a writable SQLite file in an existing writable directory, or unset it.", ex);
        }
    }

    private static int Fail(string message, int exitCode)
    {
        Console.Error.WriteLine($"ServiceBusLite.Native: {message}");
        return exitCode;
    }
}

internal sealed record NativeConfiguration(int AdminPort, int AmqpPort, string? MetadataPath);
