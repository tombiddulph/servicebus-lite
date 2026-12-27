using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Management;
using ServiceBusLite.Native;
using ServiceBusLite.Native.Clock;
using ServiceBusLite.Native.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;

namespace ServiceBusLite;

public sealed partial class AmqpHost : IDisposable
{
    private readonly QueueMetadataStore? _ownedStore;
    private readonly NativeQueues _queues;
    private readonly NativeListener _listener;
    private readonly QueueDeliveryHook _delivery;
    private readonly NativeCbsEndpoint _cbs;
    private readonly NativeManagementEndpoint _management;
    private readonly NativeGrants? _grants;
    private readonly NativeSessions _sessions;
    private readonly NativeTransactions _transactions;
    internal NativeDiagnostics DiagnosticsSource { get; }
    internal NativeRouting Routing => _queues.Routing;
    internal Broker.Diagnostics.MessageFlowTracker? FlowTracker => _queues.FlowTracker;
    internal QueueMetadataStore Store { get; }
    internal DateTimeOffset StartedAt { get; }
    internal int? LocalAmqpPort { get; }
    internal Uri? LocalAdministration { get; set; }
    private readonly TimeProvider _clock;
    private int _disposed;

    internal NativeListener Listener => _listener;
    public bool IsReady => _listener.IsStarted;
    public bool IsTls => _listener.Options.TlsCertificate is not null;
    public bool IsSasValidationEnabled { get; }
    internal NativeEntityRegistry Registry => _queues.Registry;
    internal NativeFaultManager? Faults { get; }
    internal BrokerClockMode ClockMode => _clock is ManualBrokerClock ? BrokerClockMode.Manual : BrokerClockMode.System;
    internal IBrokerClockManager? ClockManager { get; }
    internal NativeListenerSnapshot Snapshot() => _listener.GetSnapshot();
    public Diagnostics.AmqpSnapshot GetAmqpSnapshot() => _listener.GetClientSnapshot();
    internal Broker.Diagnostics.DiagnosticHistory History => DiagnosticsSource.History;
    public Management.IManagementReader CreateManagementReader(bool? configFile = null) =>
        new NativeReader(this, Store, _clock, configFile);

    public AmqpHost(int port, QueueMetadataStore? store = null, bool listenOnAllInterfaces = false,
        SqlOptions? sqlOptions = null, LocalSecurityOptions? security = null, TimeProvider? timeProvider = null,
        FaultInjectionOptions? faultInjection = null,
        bool enableFlowTracing = false)
    {
        if (security?.Identity is not null && listenOnAllInterfaces)
        {
            throw new ArgumentException("Synthetic identity requires loopback AMQPS.", nameof(security));
        }
        _clock = timeProvider ?? TimeProvider.System;
        if (_clock is ManualBrokerClock manualClock)
        {
            ClockManager = new NativeBrokerClockManager(manualClock, AdvanceTime, GetClockSnapshot);
        }
        StartedAt = _clock.GetUtcNow();
        LocalAmqpPort = listenOnAllInterfaces ? null : port;
        IsSasValidationEnabled = security?.Policies is not null;
        if (security is { Policies: not null } or { Identity: not null })
        {
            _grants = new NativeGrants(security);
        }
        try
        {
            if (store is null)
            {
                store = _ownedStore = new QueueMetadataStore(sqlOptions: sqlOptions);
                store.TryAdd(new QueueMetadata("orders", DefaultQueueXml));
            }
            Store = store;
            _queues = new NativeQueues(store, _clock, enableFlowTracing);
            DiagnosticsSource = new NativeDiagnostics(Registry, Snapshot, Registry.History, isReady: () => IsReady,
                databasePath: store.DatabasePath, timeProvider: _clock, listenForOperations: false);
            store.MissingEntityObserved = DiagnosticsSource.RecordMissingEntity;
            if (faultInjection is { Enabled: true })
            {
                Faults = new NativeFaultManager(faultInjection, DiagnosticsSource.History, _clock);
            }

            _cbs = _grants is null
                ? NativeCbsEndpoint.CreateUnsecuredLoopback(_clock, ValidateCbsAudience)
                : new NativeCbsEndpoint(_grants.Validate, _clock, ValidateCbsAudience);
            _sessions = new NativeSessions(Registry, _clock, () => IsReady, Faults);
            _transactions = new NativeTransactions(new NativeTransactionOptions
            {
                Grants = _grants, TimeProvider = _clock, Registry = Registry, MessageStore = _queues.Storage,
                Routing = new NativeTransactionRoutingHooks
                {
                    ResolveTarget = address => Registry.TryGet(address, out var target) && target.CanSend ? target.RootQueue : null,
                    CollectTargets = (queue, targets) =>
                    {
                        targets.Add(queue);
                        Routing.ExpandTransactionForwardingTargets(targets);
                    }
                }
            });
            _delivery = new QueueDeliveryHook(_sessions)
            {
                Transactions = _transactions,
                Routing = Routing,
                Faults = Faults,
            };
            _management = new NativeManagementEndpoint(Registry, AuthorizeManagement, _sessions.ResolveSessionOwner,
                Store, Faults, DiagnosticsSource.RecordMissingEntity);
            _listener = new NativeListener(new NativeListenerOptions
            {
                Port = port,
                TlsCertificate = security?.TlsCertificate,
                ListenOnAllInterfaces = listenOnAllInterfaces,
                TimeProvider = _clock
            }, Registry, new NativeListenerHooks
            {
                Delivery = _delivery, Management = _management, Cbs = _cbs, Grants = _grants,
                SessionAttach = _sessions, Coordinator = _transactions, ConnectionEvent = DiagnosticsSource.OnConnectionEvent,
                MissingEntity = DiagnosticsSource.RecordMissingEntity, Faults = Faults
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    internal const string DefaultQueueXml =
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>""";

    private (int StatusCode, string StatusDescription) ValidateCbsAudience(string? audience)
    {
        // Azure validates the entity-scoped audience on put-token and returns 404
        // with an entity-qualified description when the entity does not exist.
        if (string.IsNullOrWhiteSpace(audience) ||
            !Uri.TryCreate(audience, UriKind.Absolute, out Uri? uri))
        {
            return (202, "Accepted");
        }

        string path = Uri.UnescapeDataString(uri.AbsolutePath).Trim('/');
        const string managementSuffix = "/$management";
        bool isManagement = path.EndsWith(managementSuffix, StringComparison.OrdinalIgnoreCase);
        if (isManagement)
        {
            path = path[..^managementSuffix.Length].TrimEnd('/');
        }

        if (path.Length == 0 || path.StartsWith('$') || Registry.TryGet(path, out _))
        {
            return (202, "Accepted");
        }

        DiagnosticsSource.RecordMissingEntity(
            isManagement ? Management.MissingEntityOperation.AmqpManagementAttach : Management.MissingEntityOperation.AmqpAttach,
            NativeMissingEntityTracker.InferEntityType(path, preferQueueForSingleSegment: false),
            path);
        return (404, $"The messaging entity '{path}' could not be found.");
    }

    private bool AuthorizeManagement(long id, string entity, string operation)
    {
        var right = operation switch
        {
            "com.microsoft:schedule-message" or "com.microsoft:cancel-scheduled-message" => SasRights.Send,
            "com.microsoft:peek-message" or "com.microsoft:receive-by-sequence-number" or
                "com.microsoft:renew-lock" or "com.microsoft:update-disposition" or
                "com.microsoft:renew-session-lock" or "com.microsoft:get-session-state" or
                "com.microsoft:set-session-state" or "com.microsoft:get-message-sessions" or
                "com.microsoft:batch-delete-messages" or
                "com.microsoft:enumerate-rules" or "com.microsoft:add-rule" or
                "com.microsoft:remove-rule" => SasRights.Listen,
            _ => SasRights.Manage
        };
        return _grants is null || _grants.IsAuthorized(id, entity, right, _clock.GetUtcNow());
    }

    internal void AddTopic(Broker.Configuration.TopicConfiguration topic)
    {
        if (Store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topic)) != TopicMutationResult.Success)
        {
            throw new InvalidOperationException("Topic already exists.");
        }
    }

    public void Start()
    {
        _listener.Start();
        Routing.Start();
        _queues.StartAutoDelete();
    }

    private BrokerClockStatus GetClockSnapshot()
    {
        DateTimeOffset? nextLock = null,
            scheduled = null,
            expiry = null;
        static DateTimeOffset? Earlier(DateTimeOffset? a, DateTimeOffset? b) =>
            b is not null && (a is null || b < a) ? b : a;
        foreach (var root in _queues.GetLiveRootQueues())
        {
            foreach (var queue in new[] { root, root.DeadLetterQueue })
            {
                var deadlines = queue.GetDebugDeadlines();
                nextLock = Earlier(nextLock, deadlines.Lock);
                scheduled = Earlier(scheduled, deadlines.Scheduled);
                expiry = Earlier(expiry, deadlines.Expiry);
            }
        }
        return new(BrokerClockMode.Manual, _clock.GetUtcNow(), nextLock, scheduled, expiry);
    }

    internal void AdvanceTime()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        Routing.AdvanceTime();
        foreach (var binding in Registry.Snapshot())
        {
            using var scope = Routing.LockForwardingClosure(binding.RootQueue);
            binding.RootQueue.ProcessTimeChange();
        }
        _queues.RunAutoDeleteSweep();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        _listener?.Dispose();
        _management?.Dispose();
        _delivery?.Dispose();
        _transactions?.Dispose();
        _sessions?.Dispose();
        _cbs?.Dispose();
        if (Store is not null && DiagnosticsSource is not null &&
            Store.MissingEntityObserved == DiagnosticsSource.RecordMissingEntity)
        {
            Store.MissingEntityObserved = null;
        }
        DiagnosticsSource?.Dispose();
        _queues?.Dispose();
        _ownedStore?.Dispose();
    }
}
