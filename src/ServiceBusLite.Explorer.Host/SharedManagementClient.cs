using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

/// <summary>
/// Singleton multiplexed async client for stateless HTTP endpoints (/health, ManagementApi,
/// and stateless ManagementCommands). Reuses a persistent local-channel connection with
/// bounded in-flight concurrency and automatic reconnection if the pipe closes.
/// Stateful owner-leased operations (receive and removal sessions) stay isolated on
/// dedicated per-owner connections via <see cref="ReceiveSessions"/> and <see cref="ScopedManagementClient"/>.
/// </summary>
internal sealed class SharedManagementClient(LocalManagementClientOptions? options = null)
    : IAsyncDisposable, IDisposable
{
    private const int MaxSharedConcurrency = 32;
    private readonly LocalManagementClientOptions _options = options ?? new LocalManagementClientOptions();
    private readonly Lock _gate = new();
    private readonly SemaphoreSlim _connectGate = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private ConnectionSlot? _current;
    private bool _disposed;

    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, static (client, ct) => client.GetBrokerAsync(ct));

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.ListEntitiesAsync(query, ct));

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.GetCountsAsync(entity, ct));

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.ListMessagesAsync(query, ct));

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.GetMessageAsync(key, ct));

    public Task<MessageSearchPage> SearchMessagesAsync(MessageSearchQuery query, long fromSequence,
        CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.SearchMessagesAsync(query, fromSequence, ct));

    public Task<WaitingEntitiesPage> ListWaitingEntitiesAsync(WaitingEntitiesQuery? query,
        CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.ListWaitingEntitiesAsync(query, ct));

    public Task<LocalMetricSnapshot> GetMetricsAsync(LocalMetricsQuery query,
        CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => client.GetMetricsAsync(query, ct));

    public Task<EntitySnapshot> GetEntityAsync(EntityTarget target, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => ((IEntityManager)client).GetAsync(target, ct));

    public Task<RuleSet> GetRulesAsync(EntityTarget target, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => ((IRuleManager)client).GetAsync(target, ct));

    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, static (client, ct) => client.ListSnapshotsAsync(ct));

    public Task<FaultRuleSet> GetFaultRulesAsync(CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, static (client, _) => Task.FromResult(client.GetRules()));

    public Task<BrokerClockStatus> GetClockAsync(CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, static (client, _) => Task.FromResult(client.GetClock()));

    public Task<MissingEntitiesSnapshot> GetMissingEntitiesAsync(CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, static (client, ct) => client.GetMissingEntitiesAsync(ct));

    public Task<MessageTraceResult> TraceMessageAsync(MessageTraceQuery query, CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, _) => Task.FromResult(client.TraceMessage(query)));

    public Task<DeadLetterDeliveryHistory> GetDeadLetterDeliveryHistoryAsync(DeadLetterDeliveryQuery query,
        CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, _) => Task.FromResult(client.GetDeadLetterDeliveryHistory(query)));

    public Task<RoutingPreview> PreviewRoutingAsync(SendRequest request, RoutingPreviewOptions? options,
        CancellationToken cancellationToken) =>
        RunReadAsync(cancellationToken, (client, ct) => Task.FromResult(
            options is not null ? client.Preview(request, options, ct) : client.Preview(request, ct)));

    public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.SendAsync(request, ct));

    public Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.RedriveAsync(request, ct));

    public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, async (client, ct) =>
        {
            await client.CancelAsync(key, ct).ConfigureAwait(false);
            return true;
        });

    public Task<EntitySnapshot> CreateEntityAsync(CreateEntity request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.CreateAsync(request, ct));

    public Task<EntitySnapshot> UpdateEntityAsync(UpdateEntity request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.UpdateAsync(request, ct));

    public Task DeleteEntityAsync(DeleteEntity request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, async (client, ct) =>
        {
            await client.DeleteAsync(request, ct).ConfigureAwait(false);
            return true;
        });

    public Task<FaultRuleSet> AddFaultRuleAsync(SaveFaultRule rule, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, _) => Task.FromResult(client.AddRule(rule)));

    public Task<FaultRuleSet> RemoveFaultRuleAsync(string id, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, _) => Task.FromResult(client.RemoveRule(id)));

    public Task<FaultRuleSet> ClearFaultRulesAsync(CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, static (client, _) => Task.FromResult(client.ClearRules()));

    public Task<RuleSet> CreateRuleAsync(SaveRule request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.CreateAsync(request, ct));

    public Task<RuleSet> UpdateRuleAsync(SaveRule request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.UpdateAsync(request, ct));

    public Task<RuleSet> DeleteRuleAsync(DeleteRule request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.DeleteAsync(request, ct));

    public Task<SnapshotInfo> SaveSnapshotAsync(SnapshotRequest request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, ct) => client.SaveSnapshotAsync(request, ct));

    public Task RestoreSnapshotAsync(RestoreSnapshotRequest request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, async (client, ct) =>
        {
            await client.RestoreSnapshotAsync(request, ct).ConfigureAwait(false);
            return true;
        });

    public Task DeleteSnapshotAsync(DeleteSnapshotRequest request, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, async (client, ct) =>
        {
            await client.DeleteSnapshotAsync(request, ct).ConfigureAwait(false);
            return true;
        });

    public Task<BrokerClockStatus> AdvanceClockAsync(TimeSpan elapsed, CancellationToken cancellationToken) =>
        RunMutationAsync(cancellationToken, (client, _) => Task.FromResult(client.Advance(elapsed)));

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068",
        Justification = "Internal helper keeps the cancellation token first to mirror ScopedManagementClient.")]
    private async Task<T> RunReadAsync<T>(CancellationToken cancellationToken,
        Func<LocalManagementClient, CancellationToken, Task<T>> action)
    {
        cancellationToken.ThrowIfCancellationRequested();
        for (int attempt = 0; attempt < 2; attempt++)
        {
            ConnectionSlot slot;
            try
            {
                slot = await AcquireSlotAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }

            try
            {
                await slot.ConcurrencyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    return await action(slot.Client, cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    slot.ConcurrencyGate.Release();
                }
            }
            catch (Exception ex) when (attempt == 0 && IsDisconnectedFault(ex, slot.Client))
            {
                InvalidateSlot(slot);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                if (!slot.Client.IsConnected)
                {
                    InvalidateSlot(slot);
                }

                throw LocalChannelErrors.Map(ex);
            }
            catch (ManagementException)
            {
                if (!slot.Client.IsConnected)
                {
                    InvalidateSlot(slot);
                }

                throw;
            }
            finally
            {
                slot.ReleaseUse();
            }
        }

        throw new ManagementException(ManagementError.Unavailable, "The local management channel is unavailable.");
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068",
        Justification = "Internal helper keeps the cancellation token first to mirror ScopedManagementClient.")]
    private async Task<T> RunMutationAsync<T>(CancellationToken cancellationToken,
        Func<LocalManagementClient, CancellationToken, Task<T>> action)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ConnectionSlot slot;
        try
        {
            slot = await AcquireSlotAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            throw LocalChannelErrors.Map(ex);
        }

        try
        {
            await slot.ConcurrencyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                return await action(slot.Client, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                slot.ConcurrencyGate.Release();
            }
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            if (!slot.Client.IsConnected)
            {
                InvalidateSlot(slot);
            }

            throw LocalChannelErrors.Map(ex);
        }
        catch (ManagementException)
        {
            if (!slot.Client.IsConnected)
            {
                InvalidateSlot(slot);
            }

            throw;
        }
        finally
        {
            slot.ReleaseUse();
        }
    }

    private static bool IsDisconnectedFault(Exception ex, LocalManagementClient client) =>
        !client.IsConnected && (LocalChannelErrors.ShouldMap(ex) ||
            ex is ManagementException { Error: ManagementError.Unavailable });

    private async Task<ConnectionSlot> AcquireSlotAsync(CancellationToken cancellationToken)
    {
        ConnectionSlot? retired = null;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_current is { } existing)
            {
                if (existing.Client.IsConnected && existing.TryAcquireUse())
                {
                    return existing;
                }

                retired = existing;
                _current = null;
            }
        }

        retired?.Retire();

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetime.Token);
        try
        {
            await _connectGate.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && _lifetime.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(SharedManagementClient));
        }

        try
        {
            retired = null;
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_current is { } existing)
                {
                    if (existing.Client.IsConnected && existing.TryAcquireUse())
                    {
                        return existing;
                    }

                    retired = existing;
                    _current = null;
                }
            }

            retired?.Retire();

            LocalManagementClient connected;
            try
            {
                connected = await LocalManagementClient.ConnectAsync(_options, linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && _lifetime.IsCancellationRequested)
            {
                throw new ObjectDisposedException(nameof(SharedManagementClient));
            }

            int limit = Math.Clamp(connected.MaxConcurrentRequests, 1, MaxSharedConcurrency);
            var slot = new ConnectionSlot(connected, limit);
            bool disposeNew = false;
            lock (_gate)
            {
                if (_disposed)
                {
                    disposeNew = true;
                }
                else
                {
                    slot.TryAcquireUse();
                    _current = slot;
                }
            }

            if (disposeNew)
            {
                slot.Retire();
                ObjectDisposedException.ThrowIf(true, this);
            }

            return slot;
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private void InvalidateSlot(ConnectionSlot slot)
    {
        bool retired = false;
        lock (_gate)
        {
            if (ReferenceEquals(_current, slot))
            {
                _current = null;
                retired = true;
            }
        }

        if (retired)
        {
            slot.Retire();
        }
    }

    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        ConnectionSlot? current;
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            current = _current;
            _current = null;
        }

        _lifetime.Cancel();

        await _connectGate.WaitAsync().ConfigureAwait(false);
        try
        {
            lock (_gate)
            {
                current ??= _current;
                _current = null;
            }
        }
        finally
        {
            _connectGate.Release();
        }

        current?.Retire();
        _connectGate.Dispose();
        _lifetime.Dispose();
    }

    private sealed class ConnectionSlot(LocalManagementClient client, int maxConcurrency)
    {
        public LocalManagementClient Client { get; } = client;
        public SemaphoreSlim ConcurrencyGate { get; } = new(maxConcurrency, maxConcurrency);
        private int _inUse;
        private int _retired;

        public bool TryAcquireUse()
        {
            while (true)
            {
                int current = Volatile.Read(ref _inUse);
                if (current < 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _inUse, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        public void ReleaseUse()
        {
            if (Interlocked.Decrement(ref _inUse) == 0 && Volatile.Read(ref _retired) != 0)
            {
                TryDispose();
            }
        }

        public void Retire()
        {
            Interlocked.Exchange(ref _retired, 1);
            if (Volatile.Read(ref _inUse) == 0)
            {
                TryDispose();
            }
        }

        private void TryDispose()
        {
            if (Interlocked.CompareExchange(ref _inUse, int.MinValue, 0) == 0)
            {
                _ = DisposeClientAsync();
            }
        }

        private async Task DisposeClientAsync()
        {
            try { await Client.DisposeAsync().ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
            finally { ConcurrencyGate.Dispose(); }
        }
    }
}
