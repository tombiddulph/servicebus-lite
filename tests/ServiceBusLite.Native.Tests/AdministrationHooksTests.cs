using System.Net;
using Microsoft.AspNetCore.Http;
using ServiceBusLite.Administration;
using ServiceBusLite.Native.Administration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("administration")]
public sealed class AdministrationHooksTests
{
    private const string QueueXml =
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" />""";

    [Fact]
    public async Task Metrics_endpoint_is_optional_and_collision_with_a_metrics_queue_is_preserved()
    {
        using var store = new QueueMetadataStore();
        store.TryAdd(new QueueMetadata("metrics", QueueXml));
        var writer = new RecordingMetricsWriter();
        await using var server = await NativeAdministrationServer.StartAsync(
            store, isReady: () => true, prometheusEnabled: false,
            hooks: new NativeAdministrationHooks { MetricsWriter = writer.WriteAsync });
        using var http = AdministrationTestSupport.Client(server);

        using var response = await http.GetAsync("/metrics");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("application/atom+xml", response.Content.Headers.ContentType?.MediaType);
        Assert.Contains("QueueDescription", await response.Content.ReadAsStringAsync(), StringComparison.Ordinal);
        Assert.Equal(0, writer.Requests);
    }

    [Fact]
    public async Task Enabled_metrics_writer_handles_get_and_head_without_faking_an_endpoint()
    {
        using var store = new QueueMetadataStore();
        store.TryAdd(new QueueMetadata("metrics", QueueXml));
        var writer = new RecordingMetricsWriter();
        await using var server = await NativeAdministrationServer.StartAsync(
            store, isReady: () => true, prometheusEnabled: true,
            hooks: new NativeAdministrationHooks { MetricsWriter = writer.WriteAsync });
        using var http = AdministrationTestSupport.Client(server);

        using (var get = await http.GetAsync("/metrics"))
        {
            Assert.Equal(HttpStatusCode.OK, get.StatusCode);
            Assert.Equal("text/plain", get.Content.Headers.ContentType?.MediaType);
            Assert.True(get.Headers.CacheControl?.NoStore);
            Assert.Equal(RecordingMetricsWriter.Payload, await get.Content.ReadAsStringAsync());
        }

        using (var head = await http.SendAsync(new HttpRequestMessage(HttpMethod.Head, "/metrics")))
        {
            Assert.Equal(HttpStatusCode.OK, head.StatusCode);
            Assert.Equal("text/plain", head.Content.Headers.ContentType?.MediaType);
            Assert.Empty(await head.Content.ReadAsByteArrayAsync());
        }

        Assert.Equal(2, writer.Requests);
    }

    [Fact]
    public async Task Enabled_metrics_requires_a_writer_hook_and_leaves_the_store_usable()
    {
        using var store = new QueueMetadataStore();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            NativeAdministrationServer.StartAsync(store, isReady: () => true, prometheusEnabled: true));
        Assert.Contains("metrics writer", error.Message, StringComparison.OrdinalIgnoreCase);
        Assert.True(store.TryAdd(new QueueMetadata("usable", QueueXml)));
    }

    [Fact]
    public async Task Environment_metrics_toggle_uses_the_injected_writer()
    {
        string? original = Environment.GetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED");
        var writer = new RecordingMetricsWriter();
        NativeAdministrationServer server;
        try
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED", "true");
            server = await NativeAdministrationServer.StartAsync(
                isReady: () => true,
                hooks: new NativeAdministrationHooks { MetricsWriter = writer.WriteAsync });
        }
        finally
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED", original);
        }

        await using (server)
        {
            using var http = AdministrationTestSupport.Client(server);
            using var response = await http.GetAsync("/metrics");
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(RecordingMetricsWriter.Payload, await response.Content.ReadAsStringAsync());
        }
    }

    [Fact]
    public async Task Telemetry_hook_marks_successful_requests_and_disposes_every_scope()
    {
        using var store = new QueueMetadataStore();
        var operations = new List<RecordingOperation>();
        var started = new List<(string Method, string Path)>();
        await using var server = await NativeAdministrationServer.StartAsync(
            store,
            isReady: () => true,
            hooks: new NativeAdministrationHooks
            {
                StartOperation = (method, path) =>
                {
                    started.Add((method, path));
                    var operation = new RecordingOperation();
                    operations.Add(operation);
                    return operation;
                }
            });
        using var http = AdministrationTestSupport.Client(server);

        using (var response = await http.GetAsync("/$Resources/queues?$skip=0&$top=1"))
        {
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        Assert.Equal(("GET", "/$Resources/queues"), started[^1]);
        Assert.True(operations[^1].Succeeded);
        Assert.True(operations[^1].Disposed);

        using (var missing = await http.GetAsync("/missing"))
        {
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        Assert.False(operations[^1].Succeeded);
        Assert.True(operations[^1].Disposed);

        using (var invalid = await AdministrationTestSupport.PutAtomAsync(http, "invalid", "<broken"))
        {
            Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
        }

        Assert.Equal(("PUT", "/invalid"), started[^1]);
        Assert.False(operations[^1].Succeeded);
        Assert.True(operations[^1].Disposed);

        int beforeHealth = started.Count;
        using (var health = await http.GetAsync("/health"))
        {
            Assert.Equal(HttpStatusCode.OK, health.StatusCode);
        }

        Assert.Equal(beforeHealth, started.Count);
        Assert.All(operations, operation => Assert.True(operation.Disposed));
    }

    [Fact]
    public async Task Telemetry_hook_can_return_no_scope()
    {
        await using var server = await NativeAdministrationServer.StartAsync(
            isReady: () => true,
            hooks: new NativeAdministrationHooks { StartOperation = (_, _) => null });
        using var http = AdministrationTestSupport.Client(server);
        using var response = await http.GetAsync("/$Resources/queues");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    private sealed class RecordingMetricsWriter
    {
        internal const string Payload = "servicebuslite_operations_total 1\n";
        private static readonly byte[] Bytes = System.Text.Encoding.UTF8.GetBytes(Payload);

        internal int Requests { get; private set; }

        internal async Task WriteAsync(HttpContext context, CancellationToken cancellationToken)
        {
            Requests++;
            context.Response.ContentType = "text/plain; version=0.0.4; charset=utf-8";
            context.Response.ContentLength = Bytes.Length;
            if (!HttpMethods.IsHead(context.Request.Method))
            {
                await context.Response.Body.WriteAsync(Bytes, cancellationToken);
            }
        }
    }

    private sealed class RecordingOperation : INativeAdministrationOperation
    {
        internal bool Succeeded { get; private set; }
        internal bool Disposed { get; private set; }

        public void Succeed() => Succeeded = true;

        public void Dispose() => Disposed = true;
    }
}
