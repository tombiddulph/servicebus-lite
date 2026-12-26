using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer;

/// <summary>Optional fast path for an out-of-process host that can run search and export as bounded operations.</summary>
public interface IExplorerManagement
{
    Task<MessageSearchPage> SearchMessagesAsync(MessageSearchQuery query, long fromSequence,
        CancellationToken cancellationToken);

    Task<LocalManagementExport> ExportSelectedAsync(IReadOnlyList<MessageSummary> selected,
        CancellationToken cancellationToken = default);

    Task<WaitingEntitiesPage> ListWaitingEntitiesAsync(WaitingEntitiesQuery? query = null,
        CancellationToken cancellationToken = default);
}

/// <summary>Optional explicit capability advertisement for hosts whose client implements many contracts.</summary>
public interface IExplorerCapabilitySource
{
    bool Supports(Type serviceType);
}

/// <summary>
/// Resolves optional management capabilities from DI first, with the original in-process reader
/// object as a fallback for hosts that registered a single multi-interface reader.
/// </summary>
public static class ExplorerServices
{
    public static bool Supports<T>(IServiceProvider services, object? fallback) where T : class =>
        Resolve<T>(services, fallback) is not null;

    public static T? Resolve<T>(IServiceProvider services, object? fallback = null) where T : class
    {
        if (services.GetService(typeof(IExplorerCapabilitySource)) is IExplorerCapabilitySource source)
        {
            return source.Supports(typeof(T)) ? services.GetService(typeof(T)) as T : null;
        }

        return services.GetService(typeof(T)) as T ?? fallback as T;
    }

    public static T Require<T>(IServiceProvider services, object? fallback = null) where T : class =>
        Resolve<T>(services, fallback)
        ?? throw new ManagementException(ManagementError.Unavailable,
            "This management operation is unavailable on the current connection.");
}
