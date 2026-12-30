using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;

namespace ServiceBusLite;

internal sealed partial class NativeReader
{
    public ActivityStatus GetActivityStatus() => host.DiagnosticsSource.GetActivityStatus();

    public ActivityPage ReadActivity(ActivityQuery query) => host.DiagnosticsSource.ReadActivity(query);

    public ConnectionActivity GetConnections() => host.DiagnosticsSource.GetConnections();

    public MissingEntitiesSnapshot GetMissingEntities() => host.DiagnosticsSource.GetMissingEntities();

    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) =>
        host.DiagnosticsSource.ReadCapturedBody(brokerInstanceId, position);

    public MessageTraceResult TraceMessage(MessageTraceQuery query) =>
        host.DiagnosticsSource.TraceMessage(query);

    public DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query) =>
        host.DiagnosticsSource.GetDeadLetterDeliveryHistory(query);

    public void SetCapture(bool enabled) => host.DiagnosticsSource.SetCapture(enabled);

    public void ClearHistory() => host.DiagnosticsSource.ClearHistory();

    public void SetBodyCapture(bool enabled) => host.DiagnosticsSource.SetBodyCapture(enabled);

    public LocalMetricSnapshot GetMetrics(int windowMinutes = 1) =>
        host.DiagnosticsSource.GetMetrics(windowMinutes);

    public LocalMetricSnapshot GetMetrics(LocalMetricsQuery query) =>
        host.DiagnosticsSource.GetMetrics(query);

    public Task<LocalMetricSnapshot> GetMetricsAsync(LocalMetricsQuery query,
        CancellationToken cancellationToken = default) =>
        host.DiagnosticsSource.GetMetricsAsync(query, cancellationToken);
}
