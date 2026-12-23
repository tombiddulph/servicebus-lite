
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Amqp;
using Amqp.Framing;
using Amqp.Handler;
using EventId = Amqp.Handler.EventId;

namespace ServiceBusLite.Diagnostics;
internal sealed class AmqpClientTracker
{
    internal const int CapacityPerKind = 1024;
    private readonly Lock _sync = new();
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<IAmqpObject, AmqpConnectionSnapshot> _connections = [];
    private readonly Dictionary<IAmqpObject, AmqpSessionSnapshot> _sessions = [];
    private readonly Dictionary<IAmqpObject, AmqpLinkSnapshot> _links = [];
    private long _nextId;
    private int _omitted;

    internal AmqpClientTracker(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public AmqpSnapshot Snapshot()
    {
        lock (_sync)
        {
            return new([.. _connections.Values], [.. _sessions.Values], [.. _links.Values], _omitted > 0);
        }
    }

    public IHandler Observe(IHandler handler) => new Observer(this, handler);

    private sealed class Observer(AmqpClientTracker tracker, IHandler handler) : IHandler
    {
        private string? _endpoint;

        public bool CanHandle(EventId id) => id is EventId.SocketAccept or EventId.ConnectionRemoteOpen
            or EventId.SessionRemoteOpen or EventId.LinkLocalOpen or EventId.SendDelivery or EventId.ReceiveDelivery
            || handler.CanHandle(id);

        public void Handle(Event e)
        {
            if (handler.CanHandle(e.Id))
            {
                handler.Handle(e);
            }

            switch (e.Id)
            {
                case EventId.SocketAccept when e.Context is Socket socket:
                    try { _endpoint = (socket.RemoteEndPoint as IPEndPoint)?.ToString(); }
                    catch (Exception ex) when (ex is SocketException or ObjectDisposedException) { }
                    break;
                case EventId.ConnectionRemoteOpen:
                    var id = ((Open)e.Context).ContainerId;
                    var hash = id is { Length: > 0 and <= 128 }
                        ? Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(id)), 0, 8) : null;
                    tracker.Opened(e, _endpoint, hash);
                    break;
                case EventId.SessionRemoteOpen:
                    tracker.Opened(e);
                    break;
                case EventId.LinkLocalOpen:
                    // The reply uses the listener's role. A rejected attach has neither terminus.
                    var attach = (Attach)e.Context;
                    var address = AmqpHost.ResolveQueueAddress(attach, !attach.Role);
                    if (address is not null && !address.EndsWith("/$MANAGEMENT", StringComparison.Ordinal))
                    {
                        tracker.Opened(e, entityPath: SafePath(address));
                    }

                    break;
                case EventId.SendDelivery or EventId.ReceiveDelivery:
                    tracker.Delivered(e);
                    break;
            }
        }

        private static string? SafePath(string address) =>
            address.Length <= 513 && address.All(c => char.IsAsciiLetterOrDigit(c) || c is '/' or '-' or '_' or '.' or '$')
                ? address[1..] : null;
    }

    private void Opened(Event e, string? endpoint = null, string? containerHash = null, string? entityPath = null)
    {
        IAmqpObject? opened;
        lock (_sync)
        {
            var now = _timeProvider.GetUtcNow();
            switch (e.Id)
            {
                case EventId.ConnectionRemoteOpen:
                    opened = Add(_connections, e.Connection, new(++_nextId, containerHash, endpoint, now, now));
                    break;
                case EventId.SessionRemoteOpen when _connections.TryGetValue(e.Connection, out var connection):
                    _connections[e.Connection] = connection with { LastActivityUtc = now };
                    opened = Add(_sessions, e.Session, new(++_nextId, connection.Id, now, now));
                    break;
                case EventId.LinkLocalOpen when _sessions.TryGetValue(e.Session, out var session)
                    && _connections.TryGetValue(e.Connection, out var parent):
                    _connections[e.Connection] = parent with { LastActivityUtc = now };
                    _sessions[e.Session] = session with { LastActivityUtc = now };
                    var role = e.Link.Role ? "Sender" : "Receiver";
                    opened = Add(_links, e.Link, new(++_nextId, session.Id, role, entityPath, now, now, 0));
                    break;
                default:
                    return;
            }
        }
        opened?.AddClosedCallback(Closed);
    }

    private IAmqpObject? Add<T>(Dictionary<IAmqpObject, T> entries, IAmqpObject key, T value)
    {
        if (entries.ContainsKey(key))
        {
            return null;
        }
        // Count overflow until close without retaining another protocol object.
        if (entries.Count == CapacityPerKind)
        {
            _omitted++;
        }
        else
        {
            entries.Add(key, value);
        }

        return key;
    }

    private void Closed(IAmqpObject sender, Error error)
    {
        lock (_sync)
        {
            if (!_links.Remove(sender) && !_sessions.Remove(sender) && !_connections.Remove(sender))
            {
                _omitted--;
            }
        }
    }

    private void Delivered(Event e)
    {
        lock (_sync)
        {
            if (!_links.TryGetValue(e.Link, out var link) ||
                !_sessions.TryGetValue(e.Session, out var session) ||
                !_connections.TryGetValue(e.Connection, out var connection))
            {
                return;
            }

            var now = _timeProvider.GetUtcNow();
            _links[e.Link] = link with { DeliveryCount = link.DeliveryCount + 1, LastActivityUtc = now };
            _sessions[e.Session] = session with { LastActivityUtc = now };
            _connections[e.Connection] = connection with { LastActivityUtc = now };
        }
    }
}
