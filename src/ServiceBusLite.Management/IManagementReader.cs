namespace ServiceBusLite.Management;

/// <summary>Read-only snapshots shared by Explorer and the local automation API.</summary>
public interface IManagementReader
{
    Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken);

    Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken);

    Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken);

    Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken);

    /// <summary>Return the exact message or fail. Never substitute a later sequence.</summary>
    Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken);
}

public enum ManagementError
{
    InvalidRequest,
    NotFound,
    StaleTarget,
    Busy,
    Unavailable,
    Uncertain
}

public sealed class ManagementException(ManagementError error, string message) : Exception(message)
{
    public ManagementError Error { get; } = error;
}
