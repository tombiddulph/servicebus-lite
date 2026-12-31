using Microsoft.AspNetCore.Http;

namespace ServiceBusLite.Native.Administration;

/// <summary>
/// Optional integration points for diagnostics and metrics without a dependency on
/// the managed host's telemetry implementation or AspNetCore.Diagnostics types.
/// </summary>
public sealed record NativeAdministrationHooks
{
    /// <summary>
    /// Writes the Prometheus response for GET/HEAD <c>/metrics</c>. Required when the
    /// metrics endpoint is enabled; a callback can set its own headers and body.
    /// </summary>
    public Func<HttpContext, CancellationToken, Task>? MetricsWriter { get; init; }

    /// <summary>
    /// Starts an operation scope for one Atom administration request. The scope is
    /// marked successful for status codes below 400 and is always disposed.
    /// </summary>
    public Func<string, string, INativeAdministrationOperation?>? StartOperation { get; init; }

    internal bool SuppressConsoleLogging { get; init; }
    internal Transport.NativeListener? WebSocketListener { get; init; }
    internal Faults.NativeFaultManager? Faults { get; init; }
    internal Action<ServiceBusLite.Management.MissingEntityOperation, ServiceBusLite.Management.MissingEntityType, string>? RecordMissingEntity { get; init; }
}

/// <summary>
/// Telemetry operation scope returned by <see cref="NativeAdministrationHooks.StartOperation"/>.
/// </summary>
public interface INativeAdministrationOperation : IDisposable
{
    void Succeed();
}
