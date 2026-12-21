using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Xml.Linq;
using Azure.Messaging.ServiceBus;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

[CollectionDefinition("telemetry", DisableParallelization = true)]
public sealed class TelemetryCollection { }

[Collection("telemetry")]
public sealed class TelemetryTests
{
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
    public void Explicit_opt_in_initializes_providers_but_sdk_disabled_wins()
    {
        using (var environment = new TelemetryEnvironment(enabled: "true"))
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

        using (var environment = new TelemetryEnvironment(enabled: "true", sdkDisabled: "true"))
        using (var providers = Telemetry.StartIfEnabled())
        {
            Assert.Null(providers);
            Assert.False(Telemetry.ActivitySource.HasListeners());
            Assert.False(Telemetry.MetricsEnabled);
        }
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
                $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={privateCredential};UseDevelopmentEmulator=true;";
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
                new[] { "servicebuslite.operation", "servicebuslite.outcome" },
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
            Assert.Contains(tag.Key, new[] { "servicebuslite.operation", "servicebuslite.outcome" }));
        Assert.All(metricTags.Where(tag => tag.Key == "servicebuslite.operation"), tag =>
            Assert.Contains(tag.Value?.ToString(), new[] { "publish", "receive", "settlement", "admin_http" }));
        Assert.All(metricTags.Where(tag => tag.Key == "servicebuslite.outcome"), tag =>
            Assert.Contains(tag.Value?.ToString(), new[] { "success", "failure" }));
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
        private readonly string? _enabled = Environment.GetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED");
        private readonly string? _sdkDisabled = Environment.GetEnvironmentVariable("OTEL_SDK_DISABLED");

        internal TelemetryEnvironment(string? enabled, string? sdkDisabled = null)
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", enabled);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", sdkDisabled);
        }

        public void Dispose()
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", _enabled);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", _sdkDisabled);
        }
    }
}
