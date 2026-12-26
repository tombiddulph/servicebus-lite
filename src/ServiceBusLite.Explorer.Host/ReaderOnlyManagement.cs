using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

internal sealed class ReaderOnlyManagement(ScopedManagementClient client) : IManagementReader, IExplorerManagement
{
    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
        client.GetBrokerAsync(cancellationToken);

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
        client.ListEntitiesAsync(query, cancellationToken);

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
        client.GetCountsAsync(entity, cancellationToken);

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
        client.ListMessagesAsync(query, cancellationToken);

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
        client.GetMessageAsync(key, cancellationToken);

    public Task<MessageSearchPage> SearchMessagesAsync(MessageSearchQuery query, long fromSequence,
        CancellationToken cancellationToken) => client.SearchMessagesAsync(query, fromSequence, cancellationToken);

    public Task<LocalManagementExport> ExportSelectedAsync(IReadOnlyList<MessageSummary> selected,
        CancellationToken cancellationToken = default) => client.ExportSelectedAsync(selected, cancellationToken);

    public Task<WaitingEntitiesPage> ListWaitingEntitiesAsync(WaitingEntitiesQuery? query = null,
        CancellationToken cancellationToken = default) => client.ListWaitingEntitiesAsync(query, cancellationToken);
}
