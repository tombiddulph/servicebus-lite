using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Xml.Linq;
using Azure.Messaging.ServiceBus;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

[CollectionDefinition("telemetry", DisableParallelization = true)]
public sealed class TelemetryCollectionDefinition { }

[Collection("telemetry")]
public sealed class TelemetryTests
{
    private static readonly string[] MetricLabelNames = ["servicebuslite.operation", "servicebuslite.outcome"];
    private static readonly string[] OperationNames = ["publish", "receive", "settlement", "admin_http"];
    private static readonly string[] Outcomes = ["success", "failure"];

    [Fact]
    public void Disabled_by_default_creates_no_application_providers()
    {
        using var environment = new TelemetryEnvironment(enabled: null);
        using var providers = Telemetry.StartIfEnabled();
        Assert.Null(providers);
        Assert.False(Telemetry.ActivitySource.HasListeners());
        Assert.False(Telemetry.MetricsEnabled);
    }

    [Fact]
    public async Task Explicit_opt_in_initializes_providers_but_sdk_disabled_wins()
    {
        await using var server = new OtlpCaptureServer();
        using (var environment = new TelemetryEnvironment(enabled: "true", otlpEndpoint: server.Endpoint))
        {
            using (var providers = Telemetry.StartIfEnabled())
            {
                Assert.NotNull(providers);
                Assert.True(Telemetry.ActivitySource.HasListeners());
                Assert.True(Telemetry.MetricsEnabled);
            }

            Assert.False(Telemetry.ActivitySource.HasListeners());
            Assert.False(Telemetry.MetricsEnabled);
        }

        using (var environment = new TelemetryEnvironment(enabled: "true", sdkDisabled: "true", otlpEndpoint: server.Endpoint))
        using (var providers = Telemetry.StartIfEnabled())
        {
            Assert.Null(providers);
            Assert.False(Telemetry.ActivitySource.HasListeners());
            Assert.False(Telemetry.MetricsEnabled);
        }
    }

    [Fact]
    public async Task Opt_in_exports_protobuf_to_loopback_and_disabled_sends_nothing()
    {
        await using var server = new OtlpCaptureServer();
        const string privateMarker = "private-marker-otlp-4381";
        using (var environment = new TelemetryEnvironment(enabled: "true", otlpEndpoint: server.Endpoint))
        {
            using (var providers = Telemetry.StartIfEnabled())
            {
                Assert.NotNull(providers);
                using var inbound = new Activity("incoming request");
                inbound.SetTag("url.full", privateMarker);
                inbound.AddBaggage("user", privateMarker);
                inbound.Start();
                using (var operation = Telemetry.StartOperation("publish"))
                {
                    Assert.NotNull(operation);
                    operation.Succeed();
                }
                inbound.Stop();
            }
        }

        await server.WaitForRequestsAsync(2, TimeSpan.FromSeconds(10));
        var exports = server.Requests;
        Assert.Equal(2, exports.Count);
        Assert.Contains(exports, request => request.Path == "/v1/traces");
        Assert.Contains(exports, request => request.Path == "/v1/metrics");
        Assert.All(exports, request =>
        {
            Assert.Equal("application/x-protobuf", request.ContentType);
            Assert.NotEmpty(request.Body);
            Assert.DoesNotContain(Encoding.UTF8.GetBytes(privateMarker), request.Body);
        });

        using (var environment = new TelemetryEnvironment(enabled: null, otlpEndpoint: server.Endpoint))
        using (var providers = Telemetry.StartIfEnabled())
        {
            Assert.Null(providers);
            using var operation = Telemetry.StartOperation("publish");
            operation?.Succeed();
        }

        await Task.Delay(TimeSpan.FromMilliseconds(500));
        Assert.Equal(exports.Count, server.Requests.Count);
    }

    [Fact]
    public async Task Captures_bounded_private_traces_and_metrics_from_real_operations()
    {
        using var environment = new TelemetryEnvironment(enabled: null);
        var activities = new List<Activity>();
        var metrics = new List<Metric>();
        using var traces = Sdk.CreateTracerProviderBuilder()
            .AddSource(Telemetry.SourceName)
            .AddInMemoryExporter(activities)
            .Build();
        using var meter = Sdk.CreateMeterProviderBuilder()
            .AddMeter(Telemetry.MeterName)
            .AddInMemoryExporter(metrics)
            .Build();

        const string privateMarker = "private-marker-7429";
        const string privateCredential = "credential-private-9182";
        var port = GetFreeLoopbackPort();
        using (var host = new AmqpHost(port))
        {
            host.Start();
            var connectionString =
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={privateCredential};UseDevelopmentEmulator=true;";
            await using var client = new ServiceBusClient(connectionString, new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });
            await using var sender = client.CreateSender("orders");
            await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
            {
                ReceiveMode = ServiceBusReceiveMode.PeekLock
            });

            await sender.SendMessageAsync(new ServiceBusMessage(privateMarker)
            {
                ApplicationProperties = { ["private"] = privateMarker }
            });
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(received);
            await receiver.CompleteMessageAsync(received);
        }

        await using (var server = await QueueAdministrationServer.StartAsync())
        using (var client = new HttpClient { BaseAddress = server.Endpoint })
        {
            client.DefaultRequestHeaders.Add("Authorization", "Bearer " + privateMarker);
            XNamespace atom = "http://www.w3.org/2005/Atom";
            XNamespace serviceBus = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
            var body = new XDocument(new XElement(atom + "entry",
                new XElement(atom + "content",
                    new XElement(serviceBus + "QueueDescription",
                        new XElement(serviceBus + "UserMetadata", privateMarker)))))
                .ToString(SaveOptions.DisableFormatting);
            using var created = await client.PutAsync("queue-" + privateMarker, new StringContent(body));
            Assert.Equal(HttpStatusCode.OK, created.StatusCode);
            using var missing = await client.GetAsync("queue-" + privateMarker + "-missing");
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        Assert.True(traces.ForceFlush());
        Assert.True(meter.ForceFlush());
        Assert.Contains(activities, activity => activity.OperationName == "servicebuslite.publish");
        Assert.Contains(activities, activity => activity.OperationName == "servicebuslite.receive");
        Assert.Contains(activities, activity => activity.OperationName == "servicebuslite.settlement");
        Assert.Contains(activities, activity => activity.OperationName == "servicebuslite.admin_http");
        Assert.Contains(activities, activity => activity.GetTagItem("servicebuslite.outcome")?.ToString() == "failure");
        Assert.All(activities, activity =>
        {
            Assert.Null(activity.Parent);
            Assert.Equal(
                ["servicebuslite.operation", "servicebuslite.outcome"],
                activity.Tags.Select(tag => tag.Key).Order(StringComparer.Ordinal));
        });

        var metricTags = GetMetricTags(metrics);
        var capturedValues = activities
            .SelectMany(activity => new[] { activity.DisplayName, activity.OperationName }
                .Concat(activity.Tags.Select(tag => tag.Value)))
            .Concat(metricTags.Select(tag => tag.Value?.ToString()));
        Assert.DoesNotContain(capturedValues, value => value?.Contains(privateMarker, StringComparison.Ordinal) == true);
        Assert.DoesNotContain(capturedValues, value => value?.Contains(privateCredential, StringComparison.Ordinal) == true);
        Assert.NotEmpty(metrics);
        Assert.All(metricTags, tag =>
            Assert.Contains(tag.Key, MetricLabelNames));
        Assert.All(metricTags.Where(tag => tag.Key == "servicebuslite.operation"), tag =>
            Assert.Contains(tag.Value?.ToString(), OperationNames));
        Assert.All(metricTags.Where(tag => tag.Key == "servicebuslite.outcome"), tag =>
            Assert.Contains(tag.Value?.ToString(), Outcomes));
    }

    private static List<KeyValuePair<string, object?>> GetMetricTags(IEnumerable<Metric> metrics)
    {
        var tags = new List<KeyValuePair<string, object?>>();
        foreach (var metric in metrics)
        {
            foreach (ref readonly var point in metric.GetMetricPoints())
            {
                foreach (var tag in point.Tags)
                {
                    tags.Add(tag);
                }
            }
        }

        return tags;
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class TelemetryEnvironment : IDisposable
    {
        private static readonly string[] Variables =
        [
            "SERVICEBUSLITE_OTEL_ENABLED",
            "OTEL_SDK_DISABLED",
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_PROTOCOL",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"
        ];

        private readonly Dictionary<string, string?> _original = Variables.ToDictionary(
            variable => variable, Environment.GetEnvironmentVariable);

        internal TelemetryEnvironment(string? enabled, string? sdkDisabled = null, Uri? otlpEndpoint = null)
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", enabled);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", sdkDisabled);
            Environment.SetEnvironmentVariable("OTEL_EXPORTER_OTLP_ENDPOINT", otlpEndpoint?.ToString());
            Environment.SetEnvironmentVariable("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");
            Environment.SetEnvironmentVariable("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", null);
            Environment.SetEnvironmentVariable("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", null);
            Environment.SetEnvironmentVariable("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", null);
            Environment.SetEnvironmentVariable("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", null);
        }

        public void Dispose()
        {
            foreach (var (variable, value) in _original)
            {
                Environment.SetEnvironmentVariable(variable, value);
            }
        }
    }

    private sealed class OtlpCaptureServer : IAsyncDisposable
    {
        private readonly HttpListener _listener = new();
        private readonly CancellationTokenSource _stop = new();
        private readonly List<CapturedExport> _requests = [];
        private readonly Task _serve;

        internal OtlpCaptureServer()
        {
            using var socket = new TcpListener(IPAddress.Loopback, 0);
            socket.Start();
            var port = ((IPEndPoint)socket.LocalEndpoint).Port;
            socket.Stop();
            Endpoint = new Uri($"http://127.0.0.1:{port}/");
            _listener.Prefixes.Add(Endpoint.ToString());
            _listener.Start();
            _serve = ServeAsync();
        }

        internal Uri Endpoint { get; }
        internal IReadOnlyList<CapturedExport> Requests
        {
            get
            {
                lock (_requests)
                {
                    return [.. _requests];
                }
            }
        }

        internal async Task WaitForRequestsAsync(int count, TimeSpan timeout)
        {
            using var timeoutSource = new CancellationTokenSource(timeout);
            while (Requests.Count < count)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), timeoutSource.Token);
            }
        }

        private async Task ServeAsync()
        {
            while (!_stop.IsCancellationRequested)
            {
                HttpListenerContext context;
                try
                {
                    context = await _listener.GetContextAsync().WaitAsync(_stop.Token);
                }
                catch (OperationCanceledException) when (_stop.IsCancellationRequested)
                {
                    return;
                }

                await using var body = new MemoryStream();
                await context.Request.InputStream.CopyToAsync(body, _stop.Token);
                lock (_requests)
                {
                    _requests.Add(new CapturedExport(
                        context.Request.Url?.AbsolutePath ?? "",
                        context.Request.ContentType ?? "",
                        body.ToArray()));
                }

                context.Response.StatusCode = (int)HttpStatusCode.OK;
                context.Response.Close();
            }
        }

        public async ValueTask DisposeAsync()
        {
            _stop.Cancel();
            _listener.Stop();
            try
            {
                await _serve.WaitAsync(TimeSpan.FromSeconds(2));
            }
            finally
            {
                _listener.Close();
                _stop.Dispose();
            }
        }
    }

    private sealed record CapturedExport(string Path, string ContentType, byte[] Body);
}
