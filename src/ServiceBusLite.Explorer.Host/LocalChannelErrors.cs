using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

internal static class LocalChannelErrors
{
    public static bool ShouldMap(Exception exception) => exception is LocalChannelException or TimeoutException or
        NotSupportedException or IOException or ObjectDisposedException;

    public static Exception Map(Exception exception) => exception switch
    {
        ManagementException or OperationCanceledException => exception,
        LocalChannelException { Error: LocalChannelError.Busy } => new ManagementException(
            ManagementError.Busy, "The local management channel is busy."),
        LocalChannelException { Error: LocalChannelError.FrameTooLarge } => new ManagementException(
            ManagementError.InvalidRequest, "The local management request is too large."),
        LocalChannelException { Error: LocalChannelError.UnsupportedOperation } => new ManagementException(
            ManagementError.Unavailable, "The local management operation is not available."),
        LocalChannelException => new ManagementException(ManagementError.Unavailable,
            "The local management channel is unavailable."),
        TimeoutException => new ManagementException(ManagementError.Unavailable,
            "The local management request timed out."),
        NotSupportedException or IOException or ObjectDisposedException => new ManagementException(
            ManagementError.Unavailable, "The local management channel is unavailable."),
        _ => exception
    };
}
