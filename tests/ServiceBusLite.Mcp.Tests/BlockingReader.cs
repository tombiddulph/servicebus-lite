using ServiceBusLite.Management;

namespace ServiceBusLite.Mcp.Tests;

/// <summary>Delegates reads to the real broker reader and can hold one list_entities call open.</summary>
internal sealed class BlockingReader(IManagementReader inner) : IManagementReader
{
    private int _blocked;
    private int _listEntitiesCalls;
    private int _totalCalls;

    public TaskCompletionSource Entered { get; private set; } = Signal();
    public TaskCompletionSource Cancelled { get; private set; } = Signal();
    public int ListEntitiesCalls => Volatile.Read(ref _listEntitiesCalls);
    public int TotalCalls => Volatile.Read(ref _totalCalls);

    public void BeginBlocking()
    {
        Entered = Signal();
        Cancelled = Signal();
        Volatile.Write(ref _blocked, 1);
    }

    public void StopBlocking() => Volatile.Write(ref _blocked, 0);

    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
        inner.GetBrokerAsync(cancellationToken);

    public async Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _totalCalls);
        Interlocked.Increment(ref _listEntitiesCalls);
        cancellationToken.ThrowIfCancellationRequested();
        if (Volatile.Read(ref _blocked) != 0)
        {
            Entered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                Cancelled.TrySetResult();
                throw;
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return await inner.ListEntitiesAsync(query, cancellationToken).ConfigureAwait(false);
    }

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _totalCalls);
        return inner.GetCountsAsync(entity, cancellationToken);
    }

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _totalCalls);
        return inner.ListMessagesAsync(query, cancellationToken);
    }

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _totalCalls);
        return inner.GetMessageAsync(key, cancellationToken);
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
