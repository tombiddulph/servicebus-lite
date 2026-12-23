using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Native;
using ServiceBusLite.Native.Management;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;

namespace ServiceBusLite;

public sealed class AmqpHost : IDisposable
{
    private readonly QueueMetadataStore? _ownedStore;
    private readonly NativeQueues _queues;
    private readonly NativeListener _listener;
    private readonly QueueDeliveryHook _delivery;
    private readonly NativeCbsEndpoint _cbs;
    private readonly NativeManagementEndpoint _management;
    private readonly NativeGrants? _grants;
    private readonly TimeProvider _clock;
    private int _disposed;

    public bool IsReady => _listener.IsStarted;
    public bool IsTls => _listener.Options.TlsCertificate is not null;
    public bool IsSasValidationEnabled { get; }
    internal NativeEntityRegistry Registry => _queues.Registry;
    internal NativeListenerSnapshot Snapshot() => _listener.GetSnapshot();
    public Diagnostics.AmqpSnapshot GetAmqpSnapshot() => _listener.GetClientSnapshot();

    public AmqpHost(int port, QueueMetadataStore? store = null, bool listenOnAllInterfaces = false,
        SqlOptions? sqlOptions = null, LocalSecurityOptions? security = null, TimeProvider? timeProvider = null)
    {
        if (security?.Identity is not null && listenOnAllInterfaces)
        {
            throw new ArgumentException("Synthetic identity requires loopback AMQPS.", nameof(security));
        }
        _clock = timeProvider ?? TimeProvider.System;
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
            _queues = new NativeQueues(store, _clock);
            _cbs = _grants is null ? NativeCbsEndpoint.CreateUnsecuredLoopback(_clock)
                : new NativeCbsEndpoint(_grants.Validate, _clock);
            _delivery = new QueueDeliveryHook();
            _management = new NativeManagementEndpoint(Registry, AuthorizeManagement);
            _listener = new NativeListener(new NativeListenerOptions
            {
                Port = port,
                TlsCertificate = security?.TlsCertificate,
                ListenOnAllInterfaces = listenOnAllInterfaces,
                TimeProvider = _clock
            }, Registry, new NativeListenerHooks
            {
                Delivery = _delivery, Management = _management, Cbs = _cbs, Grants = _grants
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

    private bool AuthorizeManagement(long id, string entity, string operation)
    {
        var right = operation switch
        {
            "com.microsoft:schedule-message" or "com.microsoft:cancel-scheduled-message" => SasRights.Send,
            "com.microsoft:peek-message" or "com.microsoft:receive-by-sequence-number" or
                "com.microsoft:renew-lock" or "com.microsoft:update-disposition" or
                "com.microsoft:renew-session-lock" or "com.microsoft:get-session-state" or
                "com.microsoft:set-session-state" or "com.microsoft:get-message-sessions" => SasRights.Listen,
            _ => SasRights.Manage
        };
        return _grants is null || _grants.IsAuthorized(id, entity, right, _clock.GetUtcNow());
    }

    public void Start() => _listener.Start();

    internal void AdvanceTime()
    {
        foreach (var binding in Registry.Snapshot())
        {
            binding.RootQueue.ProcessTimeChange();
        }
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
        _cbs?.Dispose();
        _queues?.Dispose();
        _ownedStore?.Dispose();
    }
}
