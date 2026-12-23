using System.Globalization;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using System.Xml.Linq;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

public sealed class QueueAdministrationServer : IAsyncDisposable
{
    internal const string CertificateError = "Set SERVICEBUSLITE_ADMIN_HTTPS_PEM to a readable, currently valid PEM certificate with its private key.";
    private X509Certificate2? _certificate;
    private const string AtomNamespace = "http://www.w3.org/2005/Atom";
    private const string ServiceBusNamespace = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private readonly WebApplication _app;
    private readonly bool _ownsStore;
    private readonly PrometheusMetrics? _prometheus;

    private QueueAdministrationServer(WebApplication app, QueueMetadataStore store, Uri endpoint, bool ownsStore,
        PrometheusMetrics? prometheus)
    {
        _app = app;
        Store = store;
        Endpoint = endpoint;
        _ownsStore = ownsStore;
        _prometheus = prometheus;
    }

    public QueueMetadataStore Store { get; }
    public Uri Endpoint { get; }
    public int Port => Endpoint.Port;
    public Task WaitForShutdownAsync() => _app.WaitForShutdownAsync();

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068",
        Justification = "Public signature keeps CancellationToken before optional parameters for existing positional callers.")]
    public static async Task<QueueAdministrationServer> StartAsync(
        QueueMetadataStore? store = null,
        CancellationToken cancellationToken = default,
        int port = 0,
        Func<bool>? isReady = null,
        bool listenOnAllInterfaces = false,
        IManagementReader? reader = null,
        string? adminAlias = null,
        string? uiOrigin = null,
        bool? prometheusEnabled = null,
        AmqpHost? metricsHost = null,
        string? httpsCertificatePath = null)
    {
        var enablePrometheus = prometheusEnabled ?? ReadPrometheusEnabled();
        if (metricsHost is null && reader is IHostMetricsSource hostSource)
        {
            metricsHost = hostSource.Host;
        }

        var ownsStore = store is null;
        store ??= new QueueMetadataStore();
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions
        {
            ApplicationName = typeof(QueueAdministrationServer).Assembly.GetName().Name,
            ContentRootPath = AppContext.BaseDirectory
        });
        // Never pick up additional unauthenticated listeners from Kestrel configuration.
        builder.Configuration.Sources.Clear();
        // Hosting diagnostics include the SignalR connection token in request URLs.
        builder.Logging.AddFilter("Microsoft.AspNetCore.Hosting.Diagnostics", LogLevel.Warning);
        X509Certificate2? certificate = null;
        if (reader is not null)
        {
            builder.AddExplorer(reader);
            if (!ownsStore)
            {
                builder.Services.AddSingleton<IConfigurationPreview>(new ConfigurationPreview(store));
                if (reader is IMessageSender)
                {
                    builder.Services.AddSingleton<IEntityManager>(new EntityManager(store));
                    builder.Services.AddSingleton<IRuleManager>(new RuleManager(store));
                }
            }
        }

        WebApplication? app = null;
        PrometheusMetrics? prometheus = null;
        try
        {
            if (httpsCertificatePath is not null)
            {
                try
                {
                    certificate = X509Certificate2.CreateFromPemFile(httpsCertificatePath);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException
                    or System.Security.Cryptography.CryptographicException or NotSupportedException)
                {
                    throw new InvalidOperationException(CertificateError);
                }
                var now = DateTime.UtcNow;
                if (now < certificate.NotBefore.ToUniversalTime() || now > certificate.NotAfter.ToUniversalTime())
                {
                    throw new InvalidOperationException(CertificateError);
                }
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
            app.UseAdministrationBoundary(listenOnAllInterfaces, reader is not null, adminAlias, uiOrigin);
            if (reader is not null)
            {
                app.MapExplorer();
            }

            app.UseRouting();
            app.MapGet("/health", () =>
            {
                var ready = isReady?.Invoke() == true;
                return Results.Json(new HealthResponse(ready), HealthJsonContext.Default.HealthResponse,
                    statusCode: ready ? 200 : 503);
            });
            if (enablePrometheus)
            {
                prometheus = new PrometheusMetrics(metricsHost);
                app.MapMethods("/metrics", ["GET", "HEAD"], context => PrometheusMetrics.WriteAsync(context, prometheus));
            }
            app.MapMethods("/{**path}", ["GET", "PUT", "DELETE"], context => HandleRequestAsync(context, store));
            await app.StartAsync(cancellationToken);
        }
        catch
        {
            try
            {
                if (app is not null)
                {
                    await app.DisposeAsync();
                }
            }
            finally
            {
                certificate?.Dispose();
                prometheus?.Dispose();
                if (ownsStore)
                {
                    store.Dispose();
                }
            }
            throw;
        }

        var addresses = app.Services.GetRequiredService<IServer>()
            .Features.Get<IServerAddressesFeature>()!.Addresses;
        var scheme = httpsCertificatePath is null ? "http://" : "https://";
        var endpoint = new Uri(addresses.Single(address => address.StartsWith(scheme, StringComparison.Ordinal)));
        return new QueueAdministrationServer(app, store, endpoint, ownsStore, prometheus) { _certificate = certificate };
    }

    private static bool ReadPrometheusEnabled() =>
        bool.TryParse(Environment.GetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED"), out var enabled) && enabled;

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _app.DisposeAsync();
        }
        finally
        {
            _certificate?.Dispose();
            _prometheus?.Dispose();
            if (_ownsStore)
            {
                Store.Dispose();
            }
        }
    }

    private static async Task HandleRequestAsync(HttpContext context, QueueMetadataStore store)
    {
        using var operation = Telemetry.StartOperation("admin_http",
            targetKind: "http", targetMethod: context.Request.Method, targetIdentity: context.Request.Path.Value);
        var path = context.Request.Path.Value?.Trim('/');
        if (await SubscriptionRuleAdministration.TryHandleAsync(context, store))
        {
            if (context.Response.StatusCode < StatusCodes.Status400BadRequest)
            {
                operation?.Succeed();
            }

            return;
        }

        if (await TopicAdministration.TryHandleAsync(context, store))
        {
            if (context.Response.StatusCode < StatusCodes.Status400BadRequest)
            {
                operation?.Succeed();
            }

            return;
        }

        if (string.Equals(path, "$Resources/queues", StringComparison.OrdinalIgnoreCase))
        {
            if (context.Request.Method != HttpMethods.Get)
            {
                context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
                return;
            }

            await WriteFeedAsync(context, store);
            operation?.Succeed();
            return;
        }

        if (string.IsNullOrWhiteSpace(path) || path.Contains('/') || path.StartsWith('$') ||
            path.Equals("health", StringComparison.OrdinalIgnoreCase))
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        switch (context.Request.Method)
        {
            case "GET":
                var existing = store.Get(path);
                if (existing is null)
                {
                    context.Response.StatusCode = StatusCodes.Status404NotFound;
                    return;
                }

                await WriteEntryAsync(context, existing);
                break;

            case "PUT":
                await PutQueueAsync(context, store, path);
                break;

            case "DELETE":
                try
                {
                    context.Response.StatusCode = store.TryRemove(path)
                        ? StatusCodes.Status204NoContent
                        : StatusCodes.Status404NotFound;
                }
                catch (InvalidOperationException)
                {
                    context.Response.StatusCode = StatusCodes.Status409Conflict;
                }
                break;
        }

        if (context.Response.StatusCode < StatusCodes.Status400BadRequest)
        {
            operation?.Succeed();
        }
    }

    private static async Task PutQueueAsync(HttpContext context, QueueMetadataStore store, string name)
    {
        try
        {
            using var reader = XmlReader.Create(context.Request.Body, new XmlReaderSettings
            {
                Async = true,
                DtdProcessing = DtdProcessing.Prohibit
            });
            var document = await XDocument.LoadAsync(reader, LoadOptions.None, context.RequestAborted);
            XNamespace atom = AtomNamespace;
            var descriptions = document.Elements(atom + "entry").Elements(atom + "content")
                .Elements(XName.Get("QueueDescription", ServiceBusNamespace)).Take(2).ToArray();
            if (descriptions.Length != 1)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            var root = descriptions[0];
            var options = QueueMetadataOptionsMapper.Parse(root);
            QueueMetadataOptionsMapper.NormalizeForwarding(root, options);
            var queue = new QueueMetadata(name, root.ToString(SaveOptions.DisableFormatting));
            var updating = context.Request.Headers.ContainsKey("If-Match");
            var succeeded = updating ? store.TryUpdate(queue) : store.TryAdd(queue);
            if (!succeeded)
            {
                context.Response.StatusCode = updating
                    ? StatusCodes.Status404NotFound
                    : StatusCodes.Status409Conflict;
                return;
            }

            await WriteEntryAsync(context, queue);
        }
        catch (Exception ex) when (ex is XmlException or FormatException or OverflowException or ArgumentException or InvalidOperationException)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
        }
    }

    private static async Task WriteFeedAsync(HttpContext context, QueueMetadataStore store)
    {
        var queues = store.GetAll();
        if (!int.TryParse(context.Request.Query["$skip"], NumberStyles.None, CultureInfo.InvariantCulture, out var skip))
        {
            skip = 0;
        }

        if (!int.TryParse(context.Request.Query["$top"], NumberStyles.None, CultureInfo.InvariantCulture, out var top))
        {
            top = 100;
        }

        var feed = AtomFeed.Create(context, "queues", queues, skip, top, queue => ToEntry(context, queue));
        context.Response.ContentType = "application/atom+xml;type=feed;charset=utf-8";
        await context.Response.WriteAsync(new XDocument(feed).ToString(SaveOptions.DisableFormatting), context.RequestAborted);
    }

    private static Task WriteEntryAsync(HttpContext context, QueueMetadata queue)
    {
        context.Response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
        return context.Response.WriteAsync(ToEntry(context, queue).ToString(SaveOptions.DisableFormatting), context.RequestAborted);
    }

    private static XElement ToEntry(HttpContext context, QueueMetadata queue)
    {
        // The JS client derives the name from the Atom ID. Never reflect the request Host.
        var id = $"{context.Request.Scheme}://127.0.0.1:{context.Connection.LocalPort}/{Uri.EscapeDataString(queue.Name)}";
        return new XElement(XName.Get("entry", AtomNamespace),
            new XElement(XName.Get("id", AtomNamespace), id),
            new XElement(XName.Get("title", AtomNamespace), queue.Name),
            new XElement(XName.Get("content", AtomNamespace),
                new XAttribute("type", "application/xml"),
                ResponseDescription(queue)));
    }

    private static XElement ResponseDescription(QueueMetadata queue)
    {
        // Sparse PUTs and configured queues omit fields required by the JS deserializer.
        // Fill only missing response values; keep persisted metadata and explicit settings intact.
        var description = XElement.Parse(queue.DescriptionXml);
        var defaults = new Broker.QueueOptions();
        void Default(string name, object value)
        {
            var field = XName.Get(name, ServiceBusNamespace);
            if (description.Element(field) is null)
            {
                description.Add(new XElement(field, value));
            }
        }

        Default("LockDuration", defaults.LockDuration);
        Default("MaxSizeInMegabytes", 1024);
        Default("RequiresDuplicateDetection", false);
        Default("RequiresSession", false);
        Default("DefaultMessageTimeToLive", TimeSpan.MaxValue);
        Default("DeadLetteringOnMessageExpiration", defaults.DeadLetterOnExpiration);
        Default("DuplicateDetectionHistoryTimeWindow", TimeSpan.FromMinutes(10));
        Default("MaxDeliveryCount", defaults.MaxDeliveryCount);
        Default("EnableBatchedOperations", true);
        Default("Status", "Active");
        Default("EnablePartitioning", false);
        Default("EnableExpress", false);
        return description;
    }
}

internal sealed record HealthResponse([property: JsonPropertyName("ready")] bool Ready);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(HealthResponse))]
internal sealed partial class HealthJsonContext : JsonSerializerContext;
