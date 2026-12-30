using System.Buffers;
using System.Text;
using System.Text.RegularExpressions;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("native-telemetry")]
public sealed class MetricsPrometheusTests
{
    [Fact]
    public void Label_escaping_writes_prometheus_escapes_as_utf8()
    {
        var buffer = new ArrayBufferWriter<byte>();
        NativePrometheusMetrics.WriteEscapedLabel(buffer, "slash\\quote\"line\n\ttab-é-😀");

        Assert.Equal("slash\\\\quote\\\"line\\n\ttab-é-😀", Encoding.UTF8.GetString(buffer.WrittenSpan));
    }

    [Fact]
    public void Prometheus_render_preserves_contract_and_omits_entities_messages_and_endpoints()
    {
        const string entity = "orders-private-4817";
        const string bodyMarker = "private-body-marker-4817";
        const string idMarker = "private-message-id-4817";
        const string reasonMarker = "private-dlq-reason-7731";
        const string propertyMarker = "private-property-marker-9024";
        const string endpointMarker = "127.0.0.1:19482";
        const string containerHash = "A1B2C3D4E5F60718";
        var history = new DiagnosticHistory();
        using var queue = new MessageQueue(entity) { History = history };
        var registry = new NativeEntityRegistry();
        registry.Register(entity, queue);

        for (int index = 0; index < 3; index++)
        {
            queue.Enqueue(new Message
            {
                Payload = Encoding.UTF8.GetBytes(bodyMarker),
                MessageId = idMarker,
                UserProperties = new Dictionary<string, object?> { ["private"] = propertyMarker }
            });
        }
        ReceivedMessage completed = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.Complete(completed.LockToken!));
        ReceivedMessage deadLettered = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.DeadLetter(deadLettered.LockToken!, reasonMarker));
        ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.NotNull(locked);
        long scheduled = queue.Schedule(new Message
        {
            Payload = Encoding.UTF8.GetBytes(bodyMarker),
            MessageId = idMarker
        }, DateTimeOffset.UtcNow.AddHours(1));
        Assert.True(scheduled > 0);

        var source = new NativeMetricSource(
            registry,
            () => new NativeListenerSnapshot(
                [new NativeConnectionInfo(1, endpointMarker, containerHash, DateTimeOffset.UnixEpoch)],
                [new NativeSessionInfo(2, 1, DateTimeOffset.UnixEpoch)],
                [
                    new NativeLinkInfo(3, 2, 1, NativeLinkKind.Entity, NativeClientRole.Sender, entity,
                        DateTimeOffset.UnixEpoch, 10, 1),
                    new NativeLinkInfo(4, 2, 1, NativeLinkKind.Management, NativeClientRole.Sender,
                        $"{entity}/$management", DateTimeOffset.UnixEpoch, 1, 0)
                ]),
            history);
        LocalMetricInput input = source.Read();
        Assert.Equal(new MessageTotals(4, 0, 3, 1, 0, 0, 1), input.Totals);
        Assert.Equal(2, input.Gauges.MainDepth);
        Assert.Equal(0, input.Gauges.Active);
        Assert.Equal(1, input.Gauges.Locked);
        Assert.Equal(1, input.Gauges.Scheduled);
        Assert.Equal(1, input.Gauges.DeadLetterDepth);
        Assert.Equal(1, input.Gauges.Connections);
        Assert.Equal(1, input.Gauges.Links);
        LocalMetricInput entityInput = Assert.Single(input.Entities!).Value;
        Assert.Equal(1, entityInput.Gauges.Links);
        Assert.Equal(1, entityInput.Gauges.Locked);
        Assert.Equal(1, entityInput.Gauges.Scheduled);
        Assert.Equal(1, entityInput.Gauges.DeadLetterDepth);

        using var prometheus = new NativePrometheusMetrics(source);
        string before = prometheus.Render();
        long beforePublishSuccess = ReadMetricCount(
            before, """servicebuslite_operations_total\{operation="publish",outcome="success"\}""");
        long beforeReceiveFailure = ReadMetricCount(
            before, """servicebuslite_operations_total\{operation="receive",outcome="failure"\}""");
        long beforePublishInfBucket = ReadMetricCount(
            before, """servicebuslite_operation_duration_seconds_bucket\{operation="publish",outcome="success",le="\+Inf"\}""");
        long beforePublishCount = ReadMetricCount(
            before, """servicebuslite_operation_duration_seconds_count\{operation="publish",outcome="success"\}""");

        using (var operation = NativeTelemetry.StartOperation("publish", targetKind: "queue", targetIdentity: entity))
        {
            Assert.NotNull(operation);
            operation!.Succeed();
        }
        using (var operation = NativeTelemetry.StartOperation("receive"))
        {
            Assert.NotNull(operation);
        }

        string body = prometheus.Render();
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

        Assert.Equal("text/plain; version=0.0.4; charset=utf-8", NativePrometheusMetrics.ContentType);
        // Parallel tests in other collections can also emit process-wide operations on NativeTelemetry,
        // so assert monotonic deltas from our baseline rather than assuming process-wide total == 1.
        long publishSuccess = ReadMetricCount(
            body, """servicebuslite_operations_total\{operation="publish",outcome="success"\}""");
        long receiveFailure = ReadMetricCount(
            body, """servicebuslite_operations_total\{operation="receive",outcome="failure"\}""");
        long publishInfBucket = ReadMetricCount(
            body, """servicebuslite_operation_duration_seconds_bucket\{operation="publish",outcome="success",le="\+Inf"\}""");
        long publishCount = ReadMetricCount(
            body, """servicebuslite_operation_duration_seconds_count\{operation="publish",outcome="success"\}""");
        Assert.True(publishSuccess >= beforePublishSuccess + 1);
        Assert.True(receiveFailure >= beforeReceiveFailure + 1);
        Assert.True(publishInfBucket >= beforePublishInfBucket + 1);
        Assert.True(publishCount >= beforePublishCount + 1);
        Assert.Equal(publishCount, publishInfBucket);
        Assert.Matches("""servicebuslite_messages_sent_total 4""", body);
        Assert.Matches("""servicebuslite_messages_delivered_total 3""", body);
        Assert.Matches("""servicebuslite_messages_completed_total 1""", body);
        Assert.Matches("""servicebuslite_messages_dead_lettered_total 1""", body);
        Assert.Matches("""servicebuslite_messages_main_depth 2""", body);
        Assert.Matches("""servicebuslite_messages_locked 1""", body);
        Assert.Matches("""servicebuslite_messages_scheduled 1""", body);
        Assert.Matches("""servicebuslite_dlq_depth 1""", body);
        Assert.Matches("""servicebuslite_connections 1""", body);
        Assert.Matches("""servicebuslite_links 1""", body);
        Assert.Matches("""servicebuslite_sqlite_bytes""", body);
        Assert.DoesNotContain("# TYPE servicebuslite_sqlite_bytes gauge\nservicebuslite_sqlite_bytes ", body);

        string[] secrets =
        [
            entity, bodyMarker, idMarker, reasonMarker, propertyMarker, endpointMarker, containerHash
        ];
        foreach (string secret in secrets)
        {
            Assert.DoesNotContain(secret, body, StringComparison.Ordinal);
        }

        foreach (Match block in Regex.Matches(body, @"\{([^}]*)\}"))
        {
            foreach (Match label in Regex.Matches(block.Groups[1].Value, @"([a-z_]+)=""([^""]*)"""))
            {
                Assert.True(label.Groups[1].Value is "operation" or "outcome" or "le");
            }
        }
    }

    [Fact]
    public void Source_truncates_entity_labels_and_keeps_namespace_gauges_unknown()
    {
        var registry = new NativeEntityRegistry();
        var queues = new List<MessageQueue>();
        try
        {
            for (int index = 0; index < NativeDiagnosticsLimits.MaxEntities + 1; index++)
            {
                var queue = new MessageQueue($"entity-{index:D2}");
                queues.Add(queue);
                registry.Register(queue.Name, queue);
            }

            var source = new NativeMetricSource(registry);
            LocalMetricInput input = source.Read();

            Assert.True(input.EntitiesTruncated);
            Assert.Equal(NativeDiagnosticsLimits.MaxEntities, input.Entities!.Count);
            Assert.Null(input.Gauges.MainDepth);
            Assert.Null(input.Gauges.Active);
            Assert.True(input.Gauges.WorkingSetBytes > 0);
            Assert.All(input.Entities.Values, entity => Assert.Equal(0, entity.Gauges.MainDepth));
        }
        finally
        {
            foreach (var queue in queues)
            {
                queue.Dispose();
            }
        }
    }

    [Fact]
    public void Source_is_unknown_until_ready_and_database_gauges_are_supplied()
    {
        using var queue = new MessageQueue("orders");
        var registry = new NativeEntityRegistry();
        registry.Register("orders", queue);
        bool ready = false;
        var source = new NativeMetricSource(
            registry, () => new NativeListenerSnapshot([], [], []), history: null,
            isReady: () => ready,
            databasePath: Path.Combine(Path.GetTempPath(), $"missing-{Guid.NewGuid():N}.db"));

        LocalMetricInput unavailable = source.Read();
        Assert.Null(unavailable.Totals.Sent);
        Assert.Null(unavailable.Gauges.Active);
        Assert.Null(unavailable.Gauges.Connections);

        ready = true;
        LocalMetricInput available = source.Read();
        Assert.Null(available.Totals.Sent);
        Assert.Equal(0, available.Gauges.Active);
        Assert.Equal(0, available.Gauges.MainDepth);
        Assert.Equal(0, available.Gauges.Connections);
        Assert.Equal(0, available.Gauges.Links);
        Assert.Null(available.Gauges.SqliteBytes);
    }

    private static long ReadMetricCount(string body, string metricPattern)
    {
        Match match = Regex.Match(body, $"^{metricPattern} ([0-9]+)$", RegexOptions.Multiline);
        return match.Success ? long.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture) : 0;
    }
}
