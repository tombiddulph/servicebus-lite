using ServiceBusLite.Management;
using ServiceBusLite.Diagnostics;

namespace ServiceBusLite;

internal sealed partial class NativeReader : IActivityReader, IActivityCapture, IMetricReader
{
    public LocalMetricSnapshot GetMetrics(int windowMinutes = 1) => host.DiagnosticsSource.GetMetrics(windowMinutes);
    public ActivityStatus GetActivityStatus() => host.DiagnosticsSource.GetActivityStatus();
    public ActivityPage ReadActivity(ActivityQuery query) => host.DiagnosticsSource.ReadActivity(query);
    public ConnectionActivity GetConnections() => host.DiagnosticsSource.GetConnections();
    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) =>
        host.DiagnosticsSource.ReadCapturedBody(brokerInstanceId, position);
    public void SetCapture(bool enabled) => host.DiagnosticsSource.SetCapture(enabled);
    public void SetBodyCapture(bool enabled) => host.DiagnosticsSource.SetBodyCapture(enabled);
    public void ClearHistory() => host.DiagnosticsSource.ClearHistory();
}
