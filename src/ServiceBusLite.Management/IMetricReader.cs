using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;

namespace ServiceBusLite.Management
{
    public interface IMetricReader
    {
        LocalMetricSnapshot GetMetrics(int windowMinutes = 1);
    }
}

namespace ServiceBusLite.Diagnostics
{
    public readonly record struct MetricGauges(
        long? Active = null, long? Locked = null, long? Deferred = null, long? Scheduled = null,
        long? DeadLetterDepth = null, long? Connections = null, long? Links = null,
        long? MainDepth = null, long? WorkingSetBytes = null, long? SqliteBytes = null);

    public sealed record MetricRates(
        double? Sent, double? RoutedCopies, double? Delivered, double? Completed, double? Abandoned,
        double? Expired, double? DeadLettered,
        double? SuccessfulPublishOperations, double? SuccessfulReceiveOperations, double? SuccessfulSettlementOperations);

    public sealed record LocalMetricSample(DateTimeOffset SampledAt, MetricRates PerSecond, MetricGauges Gauges,
        IReadOnlyDictionary<EntityId, LocalMetricSample>? Entities = null, bool EntitiesTruncated = false);

    public sealed record LocalMetricSnapshot(
        int WindowMinutes, double SampleAgeSeconds, IReadOnlyList<LocalMetricSample> Samples);
}
