using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Xml.Linq;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;

namespace ServiceBusLite.Native.Administration;

/// <summary>
/// Headless HTTP/HTTPS and Atom administration listener for the native broker.
/// It keeps the request boundary, health gating, HTTPS, alias handling and Atom
/// contracts of the managed server without Razor, Explorer or Blazor dependencies.
/// </summary>
public sealed class NativeAdministrationServer : IAsyncDisposable
{
    public const string CertificateError =
        "Set SERVICEBUSLITE_ADMIN_HTTPS_PEM to a readable, currently valid PEM certificate with its private key.";

    private readonly WebApplication _app;
    private readonly X509Certificate2? _certificate;
    private readonly bool _ownsStore;

    private NativeAdministrationServer(
        WebApplication app,
        QueueMetadataStore store,
        Uri endpoint,
        X509Certificate2? certificate,
        bool ownsStore)
    {
        _app = app;
        _certificate = certificate;
        _ownsStore = ownsStore;
        Store = store;
        Endpoint = endpoint;
    }

    public QueueMetadataStore Store { get; }
    public Uri Endpoint { get; }
    public int Port => Endpoint.Port;
    internal CancellationToken ApplicationStopping => _app.Lifetime.ApplicationStopping;

    public Task WaitForShutdownAsync(CancellationToken cancellationToken = default) =>
        _app.WaitForShutdownAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken = default) =>
        _app.StopAsync(cancellationToken);

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068",
        Justification = "Public signature keeps CancellationToken before optional parameters to match the managed administration server.")]
    public static async Task<NativeAdministrationServer> StartAsync(
        QueueMetadataStore? store = null,
        CancellationToken cancellationToken = default,
        int port = 0,
        Func<bool>? isReady = null,
        bool listenOnAllInterfaces = false,
        string? adminAlias = null,
        string? httpsCertificatePath = null,
        bool? prometheusEnabled = null,
        NativeAdministrationHooks? hooks = null)
    {
        NativeAdministrationHooks effectiveHooks = hooks ?? new NativeAdministrationHooks
        {
            StartOperation = Diagnostics.NativeTelemetry.StartHttpOperation
        };
        bool enableMetrics = prometheusEnabled ?? ReadPrometheusEnabled();
        if (enableMetrics && effectiveHooks.MetricsWriter is null)
        {
            throw new InvalidOperationException(
                "Metrics are enabled but no metrics writer is configured in NativeAdministrationHooks.");
        }

        if (effectiveHooks.WebSocketListener?.Options.TlsCertificate is not null && httpsCertificatePath is null)
        {
            throw new InvalidOperationException(
                "AMQP over WebSockets requires SERVICEBUSLITE_ADMIN_HTTPS_PEM when AMQP TLS is enabled.");
        }
        bool ownsStore = store is null;
        QueueMetadataStore effectiveStore = store ?? new QueueMetadataStore();
        WebApplication? app = null;
        X509Certificate2? certificate = null;
        try
        {
            var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions
            {
                ApplicationName = typeof(NativeAdministrationServer).Assembly.GetName().Name,
                ContentRootPath = AppContext.BaseDirectory
            });
            // Never pick up additional unauthenticated listeners from Kestrel configuration.
            builder.Configuration.Sources.Clear();
            // Hosting diagnostics include request URLs; keep them out of routine request logs.
            builder.Logging.AddFilter("Microsoft.AspNetCore.Hosting.Diagnostics", LogLevel.Warning);
            if (effectiveHooks.SuppressConsoleLogging)
            {
                // An interactive session owns the terminal, including during health probes.
                builder.Logging.AddFilter<ConsoleLoggerProvider>(null, LogLevel.None);
            }

            if (httpsCertificatePath is not null)
            {
                certificate = LoadCertificate(httpsCertificatePath);
            }

            builder.WebHost.ConfigureKestrel(options =>
            {
                options.Limits.MaxRequestBodySize = 256 * 1024;
                options.Listen(listenOnAllInterfaces ? IPAddress.Any : IPAddress.Loopback, port, listen =>
                {
                    if (certificate is not null)
                    {
                        listen.UseHttps(certificate);
                    }
                });
            });
            app = builder.Build();
            app.UseNativeAdministrationBoundary(listenOnAllInterfaces, adminAlias);
            if (effectiveHooks.WebSocketListener is { } listener)
            {
                app.UseWebSockets();
                var stopping = app.Lifetime.ApplicationStopping;
                app.MapGet("/$servicebus/websocket", (HttpContext context) =>
                    AcceptWebSocketAsync(context, listener, stopping));
            }
            app.UseRouting();

            app.MapGet("/health", (HttpContext context) =>
            {
                bool ready = isReady?.Invoke() == true;
                context.Response.Headers.CacheControl = "no-store";
                return Results.Json(new NativeHealthResponse(ready),
                    NativeAdministrationJsonContext.Default.NativeHealthResponse,
                    statusCode: ready ? StatusCodes.Status200OK : StatusCodes.Status503ServiceUnavailable);
            });
            if (enableMetrics)
            {
                app.MapMethods("/metrics", ["GET", "HEAD"], (HttpContext context) =>
                {
                    context.Response.Headers.CacheControl = "no-store";
                    return effectiveHooks.MetricsWriter!(context, context.RequestAborted);
                });
            }

            app.MapMethods("/{**path}", ["GET", "PUT", "DELETE"], (HttpContext context) =>
                HandleRequestAsync(context, effectiveStore, effectiveHooks.StartOperation, effectiveHooks.Faults,
                    effectiveHooks.RecordMissingEntity));
            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            var addresses = app.Services.GetRequiredService<IServer>()
                .Features.Get<IServerAddressesFeature>()!.Addresses;
            string scheme = httpsCertificatePath is null ? "http://" : "https://";
            var endpoint = new Uri(addresses.Single(address => address.StartsWith(scheme, StringComparison.Ordinal)));
            var server = new NativeAdministrationServer(app, effectiveStore, endpoint, certificate, ownsStore);
            app = null;
            certificate = null;
            return server;
        }
        catch
        {
            try
            {
                if (app is not null)
                {
                    await app.DisposeAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                certificate?.Dispose();
                if (ownsStore)
                {
                    effectiveStore.Dispose();
                }
            }

            throw;
        }
    }

    private static async Task AcceptWebSocketAsync(
        HttpContext context, Transport.NativeListener listener, CancellationToken stopping)
    {
        var request = context.Request;
        var connection = context.Connection;
        if (request.Headers.Keys.Any(name => name.StartsWith("Sec-Fetch-", StringComparison.OrdinalIgnoreCase)))
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return;
        }
        var protocol = context.WebSockets.WebSocketRequestedProtocols
            .FirstOrDefault(value => value is "amqp" or "AMQPWSB10");
        if (request.Path.Value is not ("/$servicebus/websocket" or "/$servicebus/websocket/") ||
            !context.WebSockets.IsWebSocketRequest || protocol is null ||
            connection.LocalIpAddress is null || connection.RemoteIpAddress is null)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }
        if (!listener.IsStarted || stopping.IsCancellationRequested)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            return;
        }

        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted, stopping);
        using var socket = await context.WebSockets.AcceptWebSocketAsync(protocol).ConfigureAwait(false);
        await listener.AcceptWebSocketAsync(socket,
            new IPEndPoint(connection.LocalIpAddress, connection.LocalPort),
            new IPEndPoint(connection.RemoteIpAddress, connection.RemotePort),
            request.IsHttps, lifetime.Token).ConfigureAwait(false);
    }

    private static async Task HandleRequestAsync(
        HttpContext context,
        QueueMetadataStore store,
        Func<string, string, INativeAdministrationOperation?>? startOperation,
        NativeFaultManager? faults,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissingHook)
    {
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing =
            recordMissingHook ?? store.MissingEntityObserved;
        string path = context.Request.Path.Value ?? string.Empty;
        using INativeAdministrationOperation? operation = startOperation?.Invoke(
            context.Request.Method, path);
        if (faults is not null)
        {
            NativeFaultDecision? fault = faults.Intercept(FaultOperation.Management, AdminEntityPath(path));
            if (fault is not null)
            {
                string target = NativeTelemetry.Target("http", path);
                if (operation is NativeOperation nativeOperation)
                {
                    nativeOperation.MarkFault(FaultRuleValidation.TypeLabel(fault.Type),
                        fault.RuleId, FaultRuleValidation.OperationLabel(fault.Operation), target);
                }

                if (fault.Type == FaultType.Latency)
                {
                    try
                    {
                        await NativeFaultManager.WaitAsync(fault, context.RequestAborted).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
                    {
                        throw;
                    }
                }
                else
                {
                    context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                    context.Response.Headers.CacheControl = "no-store";
                    return;
                }
            }
        }

        if (HttpMethods.IsGet(context.Request.Method) &&
            string.Equals(context.Request.Path.Value?.Trim('/'), "$namespaceinfo", StringComparison.OrdinalIgnoreCase))
        {
            XNamespace atom = AtomFeed.Atom;
            XNamespace ns = QueueMetadataStore.ServiceBusNamespace;
            var name = store.NamespaceName;
            var now = store.Clock.GetUtcNow();
            string url = AtomFeed.SafeUrl(context, "$namespaceinfo");
            string timestamp = AtomFeed.Timestamp(now);
            var entry = new XElement(atom + "entry",
                new XElement(atom + "id", url),
                new XElement(atom + "title", name),
                new XElement(atom + "published", timestamp),
                new XElement(atom + "updated", timestamp),
                new XElement(atom + "author", new XElement(atom + "name", name)),
                new XElement(atom + "link",
                    new XAttribute("rel", "self"),
                    new XAttribute("href", url)),
                new XElement(atom + "content", new XAttribute("type", "application/xml"),
                    new XElement(ns + "NamespaceInfo",
                        new XElement(ns + "Name", name),
                        new XElement(ns + "NamespaceType", "Messaging"),
                        new XElement(ns + "CreatedTime", timestamp),
                        new XElement(ns + "ModifiedTime", timestamp),
                        new XElement(ns + "MessagingSKU", "Standard"),
                        new XElement(ns + "MessagingUnits", 1),
                        new XElement(ns + "Alias", string.Empty))));
            context.Response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
            await context.Response.WriteAsync(entry.ToString(), context.RequestAborted);
            MarkSucceeded(context, operation);
            return;
        }
        if (await SubscriptionRuleAdministration.TryHandleAsync(context, store, recordMissing).ConfigureAwait(false))
        {
            MarkSucceeded(context, operation);
            return;
        }

        if (await TopicAdministration.TryHandleAsync(context, store, recordMissing).ConfigureAwait(false))
        {
            MarkSucceeded(context, operation);
            return;
        }

        if (await NativeQueueAtomAdministration.TryHandleAsync(context, store, recordMissing).ConfigureAwait(false))
        {
            MarkSucceeded(context, operation);
            return;
        }

        context.Response.StatusCode = StatusCodes.Status404NotFound;
    }

    private static string? AdminEntityPath(string path)
    {
        string trimmed = path.Trim('/');
        if (trimmed.Length == 0 || trimmed.StartsWith('$') ||
            trimmed.Equals("health", StringComparison.OrdinalIgnoreCase) ||
            trimmed.Equals("metrics", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        string[] parts = trimmed.Split('/');
        if (parts.Length >= 3 && parts[1].Equals("Subscriptions", StringComparison.OrdinalIgnoreCase))
        {
            return $"{parts[0]}/Subscriptions/{parts[2]}";
        }

        return parts.Length == 1 ? parts[0] : null;
    }

    private static void MarkSucceeded(HttpContext context, INativeAdministrationOperation? operation)
    {
        if (context.Response.StatusCode < StatusCodes.Status400BadRequest)
        {
            operation?.Succeed();
        }
    }

    internal static bool ReadPrometheusEnabled() =>
        bool.TryParse(Environment.GetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED"), out bool enabled) && enabled;

    private static X509Certificate2 LoadCertificate(string path)
    {
        X509Certificate2 certificate;
        try
        {
            certificate = X509Certificate2.CreateFromPemFile(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException
            or System.Security.Cryptography.CryptographicException or NotSupportedException)
        {
            throw new InvalidOperationException(CertificateError, ex);
        }

        DateTime now = DateTime.UtcNow;
        if (!certificate.HasPrivateKey ||
            now < certificate.NotBefore.ToUniversalTime() ||
            now > certificate.NotAfter.ToUniversalTime())
        {
            certificate.Dispose();
            throw new InvalidOperationException(CertificateError);
        }

        return certificate;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _app.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _certificate?.Dispose();
            if (_ownsStore)
            {
                Store.Dispose();
            }
        }
    }
}
