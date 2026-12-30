using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;

namespace ServiceBusLite.Management
{
    public interface IMetricReader
    {
        LocalMetricSnapshot GetMetrics(int windowMinutes = 1);

        LocalMetricSnapshot GetMetrics(LocalMetricsQuery query)
        {
            ArgumentNullException.ThrowIfNull(query);
            return LocalMetricProjection.Apply(GetMetrics(query.WindowMinutes), query);
        }

        Task<LocalMetricSnapshot> GetMetricsAsync(LocalMetricsQuery query,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(query);
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(GetMetrics(query));
        }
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

    public sealed record LocalMetricsQuery(
        int WindowMinutes = 1,
        EntityId? EntityScope = null,
        bool ScopeFiltered = false,
        DateTimeOffset? SinceUtc = null);

    public sealed record LocalMetricSnapshot(
        int WindowMinutes, double SampleAgeSeconds, IReadOnlyList<LocalMetricSample> Samples,
        IReadOnlyList<EntityId>? AvailableEntities = null, Guid? BrokerInstanceId = null);

    internal static class LocalMetricProjection
    {
        private static readonly MetricRates EmptyRates = new(
            null, null, null, null, null, null, null, null, null, null);

        public static LocalMetricSnapshot Apply(LocalMetricSnapshot snapshot, LocalMetricsQuery query)
        {
            if (!query.ScopeFiltered && query.SinceUtc is null)
            {
                return snapshot;
            }

            IReadOnlyList<LocalMetricSample> samples = snapshot.Samples;
            IReadOnlyList<EntityId>? availableEntities = null;
            if (query.ScopeFiltered)
            {
                availableEntities = snapshot.AvailableEntities
                    ?? (samples.Count > 0 && samples[^1].Entities is { Count: > 0 } latestEntities
                        ? Array.AsReadOnly(latestEntities.Keys.ToArray())
                        : Array.Empty<EntityId>());
            }

            var filtered = new List<LocalMetricSample>(samples.Count);
            foreach (LocalMetricSample sample in samples)
            {
                if (query.SinceUtc is { } since && sample.SampledAt <= since)
                {
                    continue;
                }

                if (!query.ScopeFiltered)
                {
                    filtered.Add(sample);
                }
                else if (query.EntityScope is null)
                {
                    filtered.Add(sample.Entities is null ? sample : sample with { Entities = null });
                }
                else
                {
                    IReadOnlyDictionary<EntityId, LocalMetricSample>? scoped =
                        sample.Entities is not null && sample.Entities.TryGetValue(query.EntityScope, out LocalMetricSample? point)
                            ? new Dictionary<EntityId, LocalMetricSample>(1) { [query.EntityScope] = point }
                            : null;
                    filtered.Add(new LocalMetricSample(
                        sample.SampledAt, EmptyRates, default, scoped, sample.EntitiesTruncated));
                }
            }

            return new LocalMetricSnapshot(
                snapshot.WindowMinutes, snapshot.SampleAgeSeconds, filtered,
                availableEntities, snapshot.BrokerInstanceId);
        }
    }
}
