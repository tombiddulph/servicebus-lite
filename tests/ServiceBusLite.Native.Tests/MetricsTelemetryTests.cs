using System.Diagnostics;
using System.Diagnostics.Metrics;
using ServiceBusLite.Native.Diagnostics;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("native-telemetry")]
public sealed class MetricsTelemetryTests
{
    [Fact]
    public void Operation_telemetry_keeps_bounded_redacted_tags_and_propagates_traceparent()
    {
        string secret = $"private-target-marker-{Guid.NewGuid():N}";
        const string traceId = "11111111111111111111111111111111";
        const string parentSpan = "2222222222222222";
        int ownerThreadId = Environment.CurrentManagedThreadId;
        var gate = new Lock();
        var activities = new List<CapturedActivity>();
        var measurements = new List<CapturedMeasurement>();
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == NativeTelemetry.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (Environment.CurrentManagedThreadId != ownerThreadId)
                {
                    return;
                }

                var tags = new Dictionary<string, string?>(StringComparer.Ordinal);
                foreach (var tag in activity.TagObjects)
                {
                    tags[tag.Key] = tag.Value?.ToString();
                }

                lock (gate)
                {
                    activities.Add(new CapturedActivity(
                        activity.OperationName, activity.ParentSpanId.ToHexString(), activity.TraceId.ToHexString(), tags));
                }
            }
        };
        ActivitySource.AddActivityListener(activityListener);
        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == NativeTelemetry.Meter && instrument.Name == "servicebuslite.operations")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            if (Environment.CurrentManagedThreadId != ownerThreadId)
            {
                return;
            }

            var copy = new Dictionary<string, string?>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                copy[tag.Key] = tag.Value?.ToString();
            }

            lock (gate)
            {
                measurements.Add(new CapturedMeasurement(value, copy));
            }
        });
        meterListener.Start();

        using (var operation = NativeTelemetry.StartOperation(
            "publish", deferTrace: true, targetKind: "queue", targetIdentity: secret))
        {
            Assert.NotNull(operation);
            operation!.StartTrace(new Dictionary<string, object?>
            {
                ["traceparent"] = $"00-{traceId}-{parentSpan}-01"
            });
            operation.Succeed();
        }

        using (var operation = NativeTelemetry.StartOperation("receive"))
        {
            Assert.NotNull(operation);
        }

        CapturedActivity[] capturedActivities;
        CapturedMeasurement[] capturedMeasurements;
        lock (gate)
        {
            capturedActivities = [.. activities];
            capturedMeasurements = [.. measurements];
        }

        Assert.Equal(2, capturedActivities.Length);
        CapturedActivity publish = Assert.Single(capturedActivities, item => item.OperationName == "servicebuslite.publish");
        Assert.Equal(traceId, publish.TraceId);
        Assert.Equal(parentSpan, publish.ParentSpanId);
        Assert.Equal("publish", publish.Tags["servicebuslite.operation"]);
        Assert.Equal("success", publish.Tags["servicebuslite.outcome"]);
        Assert.Equal(2, publish.Tags.Count);
        CapturedActivity receive = Assert.Single(capturedActivities, item => item.OperationName == "servicebuslite.receive");
        Assert.Equal("receive", receive.Tags["servicebuslite.operation"]);
        Assert.Equal("failure", receive.Tags["servicebuslite.outcome"]);

        Assert.Equal(2, capturedMeasurements.Length);
        Assert.Contains(capturedMeasurements, item => item.Value == 1 &&
            item.Tags["servicebuslite.operation"] == "publish" &&
            item.Tags["servicebuslite.outcome"] == "success");
        Assert.Contains(capturedMeasurements, item => item.Value == 1 &&
            item.Tags["servicebuslite.operation"] == "receive" &&
            item.Tags["servicebuslite.outcome"] == "failure");
        Assert.All(capturedActivities, item =>
        {
            Assert.DoesNotContain(secret, item.OperationName, StringComparison.Ordinal);
            Assert.All(item.Tags.Values, value => Assert.DoesNotContain(secret, value, StringComparison.Ordinal));
        });
        Assert.All(capturedMeasurements, item =>
            Assert.All(item.Tags.Values, value => Assert.DoesNotContain(secret, value, StringComparison.Ordinal)));
    }

    [Fact]
    public void Otlp_export_is_off_by_default_and_sdk_disable_wins()
    {
        string? enabled = Environment.GetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED");
        string? disabled = Environment.GetEnvironmentVariable("OTEL_SDK_DISABLED");
        try
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", null);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", null);
            Assert.Null(NativeTelemetry.StartIfEnabled());

            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", "true");
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", "true");
            Assert.Null(NativeTelemetry.StartIfEnabled());
        }
        finally
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", enabled);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", disabled);
        }
    }

    private sealed record CapturedActivity(
        string OperationName, string ParentSpanId, string TraceId, Dictionary<string, string?> Tags);

    private sealed record CapturedMeasurement(long Value, Dictionary<string, string?> Tags);
}
