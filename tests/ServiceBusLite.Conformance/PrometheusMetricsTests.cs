using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.RegularExpressions;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Diagnostics;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("telemetry")]
public sealed class PrometheusMetricsTests
{
    private const string QueueXml =
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" />""";
    private static readonly string[] MetricLabelNames = ["operation", "outcome", "le"];
    private static readonly string[] OperationNames = ["publish", "receive", "settlement", "admin_http"];
    private static readonly string[] Outcomes = ["success", "failure"];

    [Fact]
    public void Label_escaping_writes_prometheus_escapes_as_utf8()
    {
        var buffer = new ArrayBufferWriter<byte>();
        Native.Diagnostics.NativePrometheusMetrics.WriteEscapedLabel(buffer, "slash\\quote\"line\n\ttab-é-😀");

        Assert.Equal("slash\\\\quote\\\"line\\n\ttab-é-😀", Encoding.UTF8.GetString(buffer.WrittenSpan));
    }

    [Fact]
    public async Task Disabled_endpoint_is_off_by_default_and_leaves_the_metrics_queue_route_untouched()
    {
        var original = Environment.GetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED");
        Environment.SetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED", null);
        try
        {
            using var store = new QueueMetadataStore();
            Assert.True(store.TryAdd(new QueueMetadata("metrics", QueueXml)));
            await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () => true);
            using var http = new HttpClient { BaseAddress = server.Endpoint };
            using var response = await http.GetAsync("/metrics");
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("application/atom+xml", response.Content.Headers.ContentType?.MediaType);
            var body = await response.Content.ReadAsStringAsync();
            Assert.Contains("QueueDescription", body);
            Assert.DoesNotContain("# HELP", body);
            Assert.False(Telemetry.MetricsEnabled);
            Assert.False(Telemetry.ActivitySource.HasListeners());
        }
        finally
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED", original);
        }
    }

    [Fact]
    public async Task Enabled_endpoint_exposes_bounded_metrics_without_message_data_or_entity_labels()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        const string privateBody = "private-body-marker-4817";
        const string privateProperty = "private-property-marker-9024";
        const string privateReason = "private-dlq-reason-7731";
        const string privateCredential = "private-credential-marker-5528";
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(
            isReady: () => host.IsReady, prometheusEnabled: true,
            hooks: new() { MetricsWriter = host.DiagnosticsSource.Prometheus.WriteResponseAsync }, cancellationToken: ct);
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={privateCredential};UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });

        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });
        await sender.SendMessageAsync(new ServiceBusMessage(privateBody)
        {
            ApplicationProperties = { ["private"] = privateProperty }
        }, ct);
        var completed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(completed);
        await receiver.CompleteMessageAsync(completed, ct);
        await sender.SendMessageAsync(new ServiceBusMessage(privateBody)
        {
            ApplicationProperties = { ["private"] = privateProperty }
        }, ct);
        var rejected = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(rejected);
        await receiver.DeadLetterMessageAsync(rejected, privateReason, privateProperty, ct);

        using var http = new HttpClient { BaseAddress = server.Endpoint };
        using var response = await http.GetAsync("/metrics", ct);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("text/plain", response.Content.Headers.ContentType?.MediaType);
        Assert.Contains("version=0.0.4", response.Content.Headers.ContentType?.ToString() ?? "");
        Assert.True(response.Headers.CacheControl?.NoStore);
        var body = await response.Content.ReadAsStringAsync(ct);

        foreach (var (name, type) in new[]
        {
            ("servicebuslite_operations_total", "counter"),
            ("servicebuslite_operation_duration_seconds", "histogram"),
            ("servicebuslite_messages_sent_total", "counter"),
            ("servicebuslite_messages_routed_copies_total", "counter"),
            ("servicebuslite_messages_delivered_total", "counter"),
            ("servicebuslite_messages_completed_total", "counter"),
            ("servicebuslite_messages_abandoned_total", "counter"),
            ("servicebuslite_messages_expired_total", "counter"),
            ("servicebuslite_messages_dead_lettered_total", "counter"),
            ("servicebuslite_messages_main_depth", "gauge"),
            ("servicebuslite_messages_active", "gauge"),
            ("servicebuslite_messages_locked", "gauge"),
            ("servicebuslite_messages_deferred", "gauge"),
            ("servicebuslite_messages_scheduled", "gauge"),
            ("servicebuslite_dlq_depth", "gauge"),
            ("servicebuslite_connections", "gauge"),
            ("servicebuslite_links", "gauge"),
            ("servicebuslite_process_working_set_bytes", "gauge"),
            ("servicebuslite_sqlite_bytes", "gauge")
        })
        {
            Assert.Contains($"# TYPE {name} {type}\n", body);
        }

        Assert.Matches(
            """servicebuslite_operations_total\{operation="publish",outcome="success"\} [1-9][0-9]*""", body);
        Assert.Matches(
            """servicebuslite_operation_duration_seconds_bucket\{operation="publish",outcome="success",le="\+Inf"\} [1-9][0-9]*""",
            body);
        Assert.Matches(
            """servicebuslite_operation_duration_seconds_count\{operation="publish",outcome="success"\} [1-9][0-9]*""",
            body);
        Assert.Matches("""servicebuslite_messages_sent_total 2""", body);
        Assert.Matches("""servicebuslite_messages_completed_total 1""", body);
        Assert.Matches("""servicebuslite_messages_dead_lettered_total 1""", body);
        Assert.Matches("""servicebuslite_dlq_depth 1""", body);
        Assert.Matches("""servicebuslite_connections [1-9][0-9]*""", body);

        foreach (var secret in new[] { privateBody, privateProperty, privateReason, privateCredential, "orders" })
        {
            Assert.DoesNotContain(secret, body, StringComparison.Ordinal);
        }

        foreach (Match block in Regex.Matches(body, @"\{([^}]*)\}"))
        {
            foreach (Match label in Regex.Matches(block.Groups[1].Value, @"([a-z_]+)=""([^""]*)"""))
            {
                var name = label.Groups[1].Value;
                var value = label.Groups[2].Value;
                Assert.Contains(name, MetricLabelNames);
                if (name == "operation")
                {
                    Assert.Contains(value, OperationNames);
                }
                else if (name == "outcome")
                {
                    Assert.Contains(value, Outcomes);
                }
            }
        }
    }

    [Fact]
    public async Task Metrics_endpoint_enforces_loopback_authority_and_same_origin()
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(
            isReady: () => host.IsReady, prometheusEnabled: true,
            hooks: new() { MetricsWriter = host.DiagnosticsSource.Prometheus.WriteResponseAsync });
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        var origin = server.Endpoint.GetLeftPart(UriPartial.Authority);

        using (var sameOrigin = new HttpRequestMessage(HttpMethod.Get, "/metrics"))
        {
            sameOrigin.Headers.Add("Origin", origin);
            using var response = await http.SendAsync(sameOrigin);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }
        using (var foreignOrigin = new HttpRequestMessage(HttpMethod.Get, "/metrics"))
        {
            foreignOrigin.Headers.Add("Origin", "http://127.0.0.1:1");
            using var response = await http.SendAsync(foreignOrigin);
            Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        }
        using (var rebound = new HttpRequestMessage(HttpMethod.Get, "/metrics"))
        {
            rebound.Headers.Host = $"metrics.invalid:{server.Port}";
            rebound.Headers.Add("Origin", $"http://metrics.invalid:{server.Port}");
            rebound.Headers.Add("X-Forwarded-Host", server.Endpoint.Authority);
            using var response = await http.SendAsync(rebound);
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        }
        using (var head = new HttpRequestMessage(HttpMethod.Head, "/metrics"))
        {
            using var response = await http.SendAsync(head);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("text/plain", response.Content.Headers.ContentType?.MediaType);
            Assert.Empty(await response.Content.ReadAsByteArrayAsync());
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
