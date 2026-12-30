using System.Security.Cryptography.X509Certificates;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;

namespace ServiceBusLite.Native.Transport;

internal sealed record NativeListenerOptions
{
    public int Port { get; init; } = 5672;
    public bool ListenOnAllInterfaces { get; init; }
    public int MaxConcurrentConnections { get; init; }
    public int MaxLinksPerSession { get; init; }
    public int MaxMessageSize { get; init; } = 256 * 1024;
    public int MaxReceiveCredit { get; init; } = 100;
    public int MaxOutboundInFlight { get; init; } = 10_000;
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public TimeSpan OperationTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeSpan? IdleTimeout { get; init; }
    public string ContainerId { get; init; } = "servicebus-lite-native";
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
    public X509Certificate2? TlsCertificate { get; init; }

    internal void Validate()
    {
        if (Port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(Port), "Port must be between 1 and 65535.");
        }

        if (MaxConcurrentConnections < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxConcurrentConnections));
        }

        if (MaxLinksPerSession < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxLinksPerSession));
        }

        if (MaxMessageSize is < 512 or > 16 * 1024 * 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxMessageSize), "MaxMessageSize must be between 512 bytes and 16 MiB.");
        }

        if (MaxReceiveCredit is < 1 or > 100_000)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxReceiveCredit));
        }

        if (MaxOutboundInFlight is < 1 or > 100_000)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxOutboundInFlight));
        }

        if (ShutdownTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ShutdownTimeout));
        }

        if (OperationTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(OperationTimeout));
        }

        if (IdleTimeout is { } idle)
        {
            if (idle <= TimeSpan.Zero || idle.TotalMilliseconds > uint.MaxValue)
            {
                throw new ArgumentOutOfRangeException(nameof(IdleTimeout));
            }
        }

        if (string.IsNullOrWhiteSpace(ContainerId) || ContainerId.Length > 128)
        {
            throw new ArgumentException("ContainerId is required and must be at most 128 characters.", nameof(ContainerId));
        }

        ArgumentNullException.ThrowIfNull(TimeProvider);

        if (TlsCertificate is { HasPrivateKey: false })
        {
            throw new ArgumentException("TlsCertificate must include a private key.", nameof(TlsCertificate));
        }
    }
}

internal sealed class NativeListenerHooks
{
    public Security.NativeGrants? Grants { get; init; }
    public NativeDeliveryHook? Delivery { get; init; }
    public NativeSessionAttachHook? SessionAttach { get; init; }
    public NativeEndpointHook? Cbs { get; init; }
    public NativeEndpointHook? Coordinator { get; init; }
    public NativeEndpointHook? Management { get; init; }
    public Action<NativeConnectionEvent>? ConnectionEvent { get; init; }
    public Action<ServiceBusLite.Management.MissingEntityOperation, ServiceBusLite.Management.MissingEntityType, string>? MissingEntity { get; init; }
    public Faults.NativeFaultManager? Faults { get; init; }
}

internal enum NativeLinkKind
{
    Entity,
    Session,
    Cbs,
    Coordinator,
    Management,
}

internal enum NativeClientRole
{
    Sender,
    Receiver,
}

internal enum NativeInboundOutcome
{
    Accept,
    Reject,
    Release,
    Custom,
}

internal readonly record struct NativeInboundResult
{
    public NativeInboundOutcome Outcome { get; init; }
    public DeliveryState? State { get; init; }
    public bool? Settled { get; init; }
    public Exception? Error { get; init; }
    public bool Batchable { get; init; }

    public static NativeInboundResult Accept(bool batchable = false) =>
        new() { Outcome = NativeInboundOutcome.Accept, Batchable = batchable };

    public static NativeInboundResult Reject(Exception error) =>
        new() { Outcome = NativeInboundOutcome.Reject, Error = error };

    public static NativeInboundResult Release() =>
        new() { Outcome = NativeInboundOutcome.Release };

    public static NativeInboundResult Settle(DeliveryState state, bool? settled = null, bool batchable = false) =>
        new() { Outcome = NativeInboundOutcome.Custom, State = state, Settled = settled, Batchable = batchable };
}

internal abstract class NativeDeliveryHook
{
    public virtual void OnLinkOpened(NativeLinkHandle link)
    {
    }

    public abstract ValueTask<NativeInboundResult> OnInboundMessageAsync(
        NativeLinkHandle link,
        AmqpMessage message,
        CancellationToken cancellationToken);

    public virtual bool SupportsInboundBatch => false;

    public virtual async ValueTask OnInboundBatchAsync(
        NativeLinkHandle link,
        IReadOnlyList<AmqpMessage> messages,
        NativeInboundResult[] results,
        CancellationToken cancellationToken)
    {
        for (int i = 0; i < messages.Count; i++)
        {
            results[i] = await OnInboundMessageAsync(link, messages[i], cancellationToken).ConfigureAwait(false);
        }
    }

    public virtual void OnOutboundCredit(NativeLinkHandle link, bool drain)
    {
    }

    public virtual void OnOutboundDisposition(NativeLinkHandle link, Delivery delivery)
    {
    }

    public abstract void OnLinkClosed(NativeLinkHandle link, Exception? error);
}

internal sealed class NativeSessionAttachContext
{
    internal NativeSessionAttachContext(
        NativeLinkHandle link,
        NativeEntityBinding entity,
        AmqpLinkSettings settings,
        Source source,
        string? sessionId,
        AmqpSession session,
        AmqpConnection connection)
    {
        Link = link;
        Entity = entity;
        Settings = settings;
        Source = source;
        SessionId = sessionId;
        Session = session;
        Connection = connection;
    }

    public NativeLinkHandle Link { get; }
    public NativeEntityBinding Entity { get; }
    public AmqpLinkSettings Settings { get; }
    public Source Source { get; }
    public string? SessionId { get; }
    public AmqpSession Session { get; }
    public AmqpConnection Connection { get; }
}

internal readonly record struct NativeSessionAttachResult(Error? Error)
{
    public static NativeSessionAttachResult Accept => default;

    public static NativeSessionAttachResult Reject(Error error) => new(error);
}

internal abstract class NativeSessionAttachHook
{
    public abstract ValueTask<NativeSessionAttachResult> AttachAsync(
        NativeSessionAttachContext context,
        CancellationToken cancellationToken);
}

internal sealed record NativeEndpointAttachContext(
    NativeLinkKind Kind,
    NativeLinkHandle Link,
    AmqpLinkSettings Settings,
    AmqpSession Session,
    AmqpConnection Connection,
    string? Address);

internal abstract class NativeEndpointHook
{
    public virtual void OnAttach(NativeEndpointAttachContext context)
    {
    }

    public virtual void OnLinkOpened(NativeLinkHandle link)
    {
    }

    public virtual void OnMessage(NativeLinkHandle link, AmqpMessage message)
    {
        link.ReleaseMessage(message);
        message.Dispose();
    }

    public virtual void OnCredit(NativeLinkHandle link, bool drain)
    {
    }

    public virtual void OnDisposition(NativeLinkHandle link, Delivery delivery)
    {
    }

    public virtual void OnClosed(NativeLinkHandle link, Exception? error)
    {
    }
}

internal enum NativeConnectionEventKind
{
    ConnectionOpened,
    ConnectionClosed,
    SessionOpened,
    SessionClosed,
    LinkOpened,
    LinkClosed,
}

internal sealed record NativeConnectionEvent(
    NativeConnectionEventKind Kind,
    long ConnectionId,
    long? SessionId,
    long? LinkId,
    string? ContainerIdHash,
    string? RemoteEndpoint,
    string? EntityPath,
    NativeLinkKind? LinkKind,
    NativeClientRole? ClientRole,
    string? ErrorCondition,
    DateTimeOffset TimestampUtc,
    uint? LinkCredit = null,
    int? UnsettledCount = null);

internal sealed record NativeConnectionInfo(
    long Id,
    string? RemoteEndpoint,
    string? ContainerIdHash,
    DateTimeOffset StartedUtc,
    string? DisplayLabel = null);

internal sealed record NativeSessionInfo(
    long Id,
    long ConnectionId,
    DateTimeOffset StartedUtc);

internal sealed record NativeLinkInfo(
    long Id,
    long SessionId,
    long ConnectionId,
    NativeLinkKind Kind,
    NativeClientRole ClientRole,
    string? EntityPath,
    DateTimeOffset StartedUtc,
    uint LinkCredit,
    int UnsettledCount,
    bool IsOpen = true,
    DateTimeOffset? LastDeliveryUtc = null,
    long DeliveryCount = 0);

internal readonly record struct NativeReceiverSummary(
    int AttachedReceivers,
    int SessionReceivers,
    long AvailableCredit);

internal sealed record NativeListenerSnapshot(
    IReadOnlyList<NativeConnectionInfo> Connections,
    IReadOnlyList<NativeSessionInfo> Sessions,
    IReadOnlyList<NativeLinkInfo> Links);
