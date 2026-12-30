using System.Text.Json;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

/// <summary>
/// Owns a shared local management IPC connection per Blazor circuit or HTTP request, plus a
/// dedicated connection per active removal review to keep pending reviews isolated. The shared connection is
/// created lazily, never retried after a transport fault, and disposed with the scope so the
/// broker releases that owner's leases, receive session and pending locks.
/// </summary>
internal sealed class ScopedManagementClient : IManagementReader, IMessageSender, IRedrive, IRoutingPreview,
    IActivityReader, IActivityCapture, IMetricReader, IConfigurationPreview, IEntityManager, IRuleManager,
    IManagementReceiver, IMessageRemoval, ISnapshotManager, IFaultManager, IBrokerClockManager,
    IExplorerManagement, IAsyncDisposable, IDisposable
{
    private readonly LocalManagementClientOptions _options;
    private readonly Lock _gate = new();
    private readonly SemaphoreSlim _connectGate = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly List<IReceiveSession> _sessions = [];
    private readonly HashSet<ScopedRemovalSession> _removals = [];
    private LocalManagementClient? _client;
    private bool _disposed;

    public ScopedManagementClient(LocalManagementClientOptions? options = null)
    {
        _options = options ?? new LocalManagementClientOptions();
    }

    public LocalManagementClient? Current
    {
        get
        {
            lock (_gate)
            {
                return _client;
            }
        }
    }

    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.GetBrokerAsync(ct));

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.ListEntitiesAsync(query, ct));

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.GetCountsAsync(entity, ct));

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.ListMessagesAsync(query, ct));

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.GetMessageAsync(key, ct));

    public Task<MessageSearchPage> SearchMessagesAsync(MessageSearchQuery query, long fromSequence,
        CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.SearchMessagesAsync(query, fromSequence, ct));

    public Task<LocalManagementExport> ExportSelectedAsync(IReadOnlyList<MessageSummary> selected,
        CancellationToken cancellationToken = default) =>
        RunAsync(cancellationToken, (client, ct) => client.ExportSelectedAsync(selected, ct));

    public Task<WaitingEntitiesPage> ListWaitingEntitiesAsync(WaitingEntitiesQuery? query = null,
        CancellationToken cancellationToken = default) =>
        RunAsync(cancellationToken, (client, ct) => client.ListWaitingEntitiesAsync(query, ct));

    public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.SendAsync(request, ct));

    public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, async (client, ct) =>
        {
            await client.CancelAsync(key, ct).ConfigureAwait(false);
            return true;
        });

    public Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.RedriveAsync(request, ct));

    public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken) =>
        RunSync(client => client.Preview(request, cancellationToken));

    public RoutingPreview Preview(SendRequest request, RoutingPreviewOptions options,
        CancellationToken cancellationToken) =>
        RunSync(client => client.Preview(request, options, cancellationToken));

    public Task<EntitySnapshot> GetAsync(EntityTarget target, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => ((IEntityManager)client).GetAsync(target, ct));

    public Task<EntitySnapshot> CreateAsync(CreateEntity request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.CreateAsync(request, ct));

    public Task<EntitySnapshot> UpdateAsync(UpdateEntity request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.UpdateAsync(request, ct));

    public Task DeleteAsync(DeleteEntity request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, async (client, ct) =>
        {
            await client.DeleteAsync(request, ct).ConfigureAwait(false);
            return true;
        });

    Task<EntitySnapshot> IEntityManager.GetAsync(EntityTarget target, CancellationToken cancellationToken) =>
        GetAsync(target, cancellationToken);

    Task<RuleSet> IRuleManager.GetAsync(EntityTarget target, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => ((IRuleManager)client).GetAsync(target, ct));

    public Task<RuleSet> CreateAsync(SaveRule request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.CreateAsync(request, ct));

    public Task<RuleSet> UpdateAsync(SaveRule request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.UpdateAsync(request, ct));

    public Task<RuleSet> DeleteAsync(DeleteRule request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.DeleteAsync(request, ct));

    public RuleTrial Simulate(RuleDefinition rule, IReadOnlyDictionary<string, JsonElement> sample) =>
        RunSync(client => client.Simulate(rule, sample));

    public LocalMetricSnapshot GetMetrics(int windowMinutes = 1) =>
        RunSync(client => client.GetMetrics(windowMinutes));

    public LocalMetricSnapshot GetMetrics(LocalMetricsQuery query) =>
        RunSync(client => client.GetMetrics(query));

    public Task<LocalMetricSnapshot> GetMetricsAsync(LocalMetricsQuery query,
        CancellationToken cancellationToken = default) =>
        RunAsync(cancellationToken, (client, ct) => client.GetMetricsAsync(query, ct));

    public ActivityStatus GetActivityStatus() => RunSync(client => client.GetActivityStatus());

    public ActivityPage ReadActivity(ActivityQuery query) => RunSync(client => client.ReadActivity(query));

    public ConnectionActivity GetConnections() => RunSync(client => client.GetConnections());

    public MissingEntitiesSnapshot GetMissingEntities() => RunSync(client => client.GetMissingEntities());

    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) =>
        RunSync(client => client.ReadCapturedBody(brokerInstanceId, position));

    public MessageTraceResult TraceMessage(MessageTraceQuery query) =>
        RunSync(client => client.TraceMessage(query));

    public DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query) =>
        RunSync(client => client.GetDeadLetterDeliveryHistory(query));

    public void SetCapture(bool enabled) => RunSyncAction(client => client.SetCapture(enabled));

    public void SetBodyCapture(bool enabled) => RunSyncAction(client => client.SetBodyCapture(enabled));

    public void ClearHistory() => RunSyncAction(client => client.ClearHistory());

    public IReadOnlyList<ConfigurationTarget> ListDefinitions() =>
        RunSync(client => client.ListDefinitions());

    public ConfigurationExport Export(ConfigurationTarget? target = null) =>
        RunSync(client => client.Export(target));

    public IReadOnlyList<string> Compare(ReadOnlyMemory<byte> file) =>
        RunSync(client => client.Compare(file));

    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.ListSnapshotsAsync(ct));

    public Task<SnapshotInfo> SaveSnapshotAsync(SnapshotRequest request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, (client, ct) => client.SaveSnapshotAsync(request, ct));

    public Task RestoreSnapshotAsync(RestoreSnapshotRequest request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, async (client, ct) =>
        {
            await client.RestoreSnapshotAsync(request, ct).ConfigureAwait(false);
            return true;
        });

    public Task DeleteSnapshotAsync(DeleteSnapshotRequest request, CancellationToken cancellationToken) =>
        RunAsync(cancellationToken, async (client, ct) =>
        {
            await client.DeleteSnapshotAsync(request, ct).ConfigureAwait(false);
            return true;
        });

    public IReceiveSession CreateSession()
    {
        IReceiveSession? session = null;
        try
        {
            var client = GetClient();
            session = new ScopedReceiveSession(client.CreateSession());
            lock (_gate)
            {
                if (_disposed)
                {
                    session.Dispose();
                    ObjectDisposedException.ThrowIf(true, this);
                }

                _sessions.Add(session);
            }

            return session;
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            session?.Dispose();
            throw LocalChannelErrors.Map(ex);
        }
    }

    public FaultRuleSet GetRules() => RunSync(client => client.GetRules());

    public FaultRuleSet AddRule(SaveFaultRule rule) => RunSync(client => client.AddRule(rule));

    public FaultRuleSet RemoveRule(string id) => RunSync(client => client.RemoveRule(id));

    public FaultRuleSet ClearRules() => RunSync(client => client.ClearRules());

    public BrokerClockStatus GetClock() => RunSync(client => client.GetClock());

    public BrokerClockStatus Advance(TimeSpan elapsed) => RunSync(client => client.Advance(elapsed));

    public BrokerClockStatus AdvanceToDeadline(DateTimeOffset target) =>
        RunSync(client => client.AdvanceToDeadline(target));

    public IRemovalSession CreateRemovalSession()
    {
        LocalManagementClient? client = null;
        try
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
            }

            client = Connect();
            var session = new ScopedRemovalSession(this, client, client.CreateRemovalSession());
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                _removals.Add(session);
            }

            return session;
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            client?.Dispose();
            throw LocalChannelErrors.Map(ex);
        }
        catch
        {
            client?.Dispose();
            throw;
        }
    }

    private LocalManagementClient Connect() =>
        LocalManagementClient.ConnectAsync(_options, CancellationToken.None).GetAwaiter().GetResult();

    private LocalManagementClient GetClient()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_client is not null)
            {
                return _client;
            }
        }

        _connectGate.Wait();
        try
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_client is not null)
                {
                    return _client;
                }
            }

            LocalManagementClient connected;
            try
            {
                connected = LocalManagementClient.ConnectAsync(_options, _lifetime.Token)
                    .GetAwaiter().GetResult();
            }
            catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
            {
                throw new ObjectDisposedException(nameof(ScopedManagementClient));
            }

            lock (_gate)
            {
                if (_disposed)
                {
                    connected.Dispose();
                    ObjectDisposedException.ThrowIf(true, this);
                }

                _client = connected;
                return connected;
            }
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private async Task<LocalManagementClient> GetClientAsync(CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_client is not null)
            {
                return _client;
            }
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetime.Token);
        try
        {
            await _connectGate.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && _lifetime.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(ScopedManagementClient));
        }

        try
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_client is not null)
                {
                    return _client;
                }
            }

            LocalManagementClient connected;
            try
            {
                connected = await LocalManagementClient.ConnectAsync(_options, linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && _lifetime.IsCancellationRequested)
            {
                throw new ObjectDisposedException(nameof(ScopedManagementClient));
            }

            bool disposeConnected = false;
            lock (_gate)
            {
                if (_disposed)
                {
                    disposeConnected = true;
                }
                else
                {
                    _client = connected;
                }
            }

            if (disposeConnected)
            {
                await connected.DisposeAsync().ConfigureAwait(false);
                ObjectDisposedException.ThrowIf(true, this);
            }

            return connected;
        }
        finally
        {
            _connectGate.Release();
        }
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1068",
        Justification = "Internal helper keeps the cancellation token first to mirror the interface methods.")]
    private async Task<T> RunAsync<T>(CancellationToken cancellationToken,
        Func<LocalManagementClient, CancellationToken, Task<T>> action)
    {
        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            var client = await GetClientAsync(cancellationToken).ConfigureAwait(false);
            return await action(client, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            throw LocalChannelErrors.Map(ex);
        }
    }

    private T RunSync<T>(Func<LocalManagementClient, T> action)
    {
        try
        {
            return action(GetClient());
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            throw LocalChannelErrors.Map(ex);
        }
    }

    private void RunSyncAction(Action<LocalManagementClient> action)
    {
        try
        {
            action(GetClient());
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            throw LocalChannelErrors.Map(ex);
        }
    }

    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        LocalManagementClient? client;
        IReceiveSession[] sessions;
        ScopedRemovalSession[] removals;
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            client = _client;
            _client = null;
            sessions = [.. _sessions];
            _sessions.Clear();
            removals = [.. _removals];
        }

        _lifetime.Cancel();

        foreach (var session in sessions)
        {
            try { session.Dispose(); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        foreach (var removal in removals)
        {
            try { removal.Dispose(); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        await _connectGate.WaitAsync().ConfigureAwait(false);
        try
        {
            lock (_gate)
            {
                client ??= _client;
                _client = null;
            }
        }
        finally
        {
            _connectGate.Release();
        }

        if (client is not null)
        {
            try { await client.DisposeAsync().ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        _connectGate.Dispose();
        _lifetime.Dispose();
    }

    private sealed class ScopedReceiveSession(IReceiveSession inner) : IReceiveSession
    {
        private int _disposed;

        public async Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return await inner.ReceiveAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public async Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return await inner.ReceiveDeferredAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public async Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return await inner.SettleAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                inner.Dispose();
            }
        }
    }

    private sealed class ScopedRemovalSession(ScopedManagementClient owner, LocalManagementClient client,
        IRemovalSession inner) : IRemovalSession, IDisposable
    {
        private int _active;

        public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken) =>
            Run(() => inner.Preview(selection, cancellationToken));

        public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken) =>
            Run(() => inner.Remove(confirmation, cancellationToken));

        public RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken) =>
            Run(() => inner.PreviewRedrive(selection, cancellationToken));

        public IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
            Action<RedriveResult>? progress = null) =>
            Run(() => inner.Redrive(confirmation, cancellationToken, progress));

        private T Run<T>(Func<T> action)
        {
            lock (owner._gate)
            {
                if (owner._disposed || !owner._removals.Contains(this))
                {
                    throw new ManagementException(ManagementError.Unavailable, "The removal session has ended.");
                }

                _active++;
            }

            try { return action(); }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
            finally
            {
                bool close;
                lock (owner._gate)
                {
                    _active--;
                    close = _active == 0 && !owner._removals.Contains(this);
                }

                if (close)
                {
                    client.Dispose();
                }
            }
        }

        public void Dispose()
        {
            // Stop accepting calls immediately. An in-flight mutation must keep its pipe until it returns.
            lock (owner._gate)
            {
                if (!owner._removals.Remove(this) || _active != 0)
                {
                    return;
                }
            }

            client.Dispose();
        }
    }
}
