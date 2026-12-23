using System.Text.Json;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

/// <summary>
/// Owns one local management IPC connection per Blazor circuit or HTTP request. The connection is
/// created lazily, never retried after a transport fault, and disposed with the scope so the
/// broker releases that owner's leases, receive session and pending locks.
/// </summary>
internal sealed class ScopedManagementClient : IManagementReader, IMessageSender, IRedrive, IRoutingPreview,
    IActivityReader, IActivityCapture, IMetricReader, IConfigurationPreview, IEntityManager, IRuleManager,
    IManagementReceiver, IMessageRemoval, IExplorerManagement, IAsyncDisposable, IDisposable
{
    private readonly LocalManagementClientOptions _options;
    private readonly Lock _gate = new();
    private readonly List<IReceiveSession> _sessions = [];
    private readonly List<LocalManagementClient> _ownedClients = [];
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

    public ActivityStatus GetActivityStatus() => RunSync(client => client.GetActivityStatus());

    public ActivityPage ReadActivity(ActivityQuery query) => RunSync(client => client.ReadActivity(query));

    public ConnectionActivity GetConnections() => RunSync(client => client.GetConnections());

    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) =>
        RunSync(client => client.ReadCapturedBody(brokerInstanceId, position));

    public void SetCapture(bool enabled) => RunSyncAction(client => client.SetCapture(enabled));

    public void SetBodyCapture(bool enabled) => RunSyncAction(client => client.SetBodyCapture(enabled));

    public void ClearHistory() => RunSyncAction(client => client.ClearHistory());

    public IReadOnlyList<ConfigurationTarget> ListDefinitions() =>
        RunSync(client => client.ListDefinitions());

    public ConfigurationExport Export(ConfigurationTarget? target = null) =>
        RunSync(client => client.Export(target));

    public IReadOnlyList<string> Compare(ReadOnlyMemory<byte> file) =>
        RunSync(client => client.Compare(file));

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

    public IRemovalSession CreateRemovalSession()
    {
        var client = Connect();
        try
        {
            var session = new ScopedRemovalSession(client.CreateRemovalSession());
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                _ownedClients.Add(client);
            }

            return session;
        }
        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
        {
            client.Dispose();
            throw LocalChannelErrors.Map(ex);
        }
        catch
        {
            client.Dispose();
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
            return _client ??= Connect();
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
            var client = GetClient();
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
        LocalManagementClient[] owned;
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
            owned = [.. _ownedClients];
            _ownedClients.Clear();
        }

        foreach (var session in sessions)
        {
            try { session.Dispose(); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        foreach (var extra in owned)
        {
            try { await extra.DisposeAsync().ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        if (client is not null)
        {
            try { await client.DisposeAsync().ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }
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

    private sealed class ScopedRemovalSession(IRemovalSession inner) : IRemovalSession
    {
        public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken)
        {
            try { return inner.Preview(selection, cancellationToken); }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken)
        {
            try { return inner.Remove(confirmation, cancellationToken); }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken)
        {
            try { return inner.PreviewRedrive(selection, cancellationToken); }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
            Action<RedriveResult>? progress = null)
        {
            try { return inner.Redrive(confirmation, cancellationToken, progress); }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }
    }
}
