using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Diagnostics;

/// <summary>
/// Bounded, protocol-object-free connection observer for the native listener's
/// connection events. It keeps only redacted connection metadata and the latest
/// activity timestamp; raw endpoints, credentials and error text are never retained.
/// </summary>
internal sealed class NativeConnectionTracker
{
    private readonly Lock _sync = new();
    private readonly Dictionary<long, ConnectionState> _connections = [];
    private readonly Dictionary<long, SessionState> _sessions = [];
    private readonly Dictionary<long, LinkState> _links = [];
    private int _omitted;

    internal void Observe(NativeConnectionEvent connectionEvent)
    {
        ArgumentNullException.ThrowIfNull(connectionEvent);
        lock (_sync)
        {
            var now = connectionEvent.TimestampUtc;
            switch (connectionEvent.Kind)
            {
                case NativeConnectionEventKind.ConnectionOpened:
                    Add(_connections, connectionEvent.ConnectionId,
                        new ConnectionState(connectionEvent.ConnectionId, SafeHash(connectionEvent.ContainerIdHash), now),
                        NativeDiagnosticsLimits.MaxConnections);
                    break;
                case NativeConnectionEventKind.ConnectionClosed:
                    RemoveConnection(connectionEvent.ConnectionId);
                    break;
                case NativeConnectionEventKind.SessionOpened:
                    if (connectionEvent.SessionId is { } sessionId &&
                        _connections.TryGetValue(connectionEvent.ConnectionId, out var openedConnection))
                    {
                        openedConnection.Touch(now);
                        Add(_sessions, sessionId, new SessionState(sessionId, connectionEvent.ConnectionId, now),
                            NativeDiagnosticsLimits.MaxSessions);
                    }
                    break;
                case NativeConnectionEventKind.SessionClosed:
                    if (connectionEvent.SessionId is { } closingSessionId)
                    {
                        RemoveSession(closingSessionId);
                    }
                    TouchConnection(connectionEvent.ConnectionId, now);
                    break;
                case NativeConnectionEventKind.LinkOpened:
                    if (connectionEvent.LinkId is { } linkId &&
                        connectionEvent.SessionId is { } linkSessionId &&
                        _sessions.TryGetValue(linkSessionId, out var session) &&
                        _connections.TryGetValue(connectionEvent.ConnectionId, out var linkConnection))
                    {
                        linkConnection.Touch(now);
                        session.Touch(now);
                        string role = connectionEvent.ClientRole?.ToString() ?? "Unknown";
                        Add(_links, linkId, new LinkState(
                            linkId,
                            linkSessionId,
                            connectionEvent.ConnectionId,
                            role,
                            SafePath(connectionEvent.EntityPath),
                            now), NativeDiagnosticsLimits.MaxLinks);
                    }
                    break;
                case NativeConnectionEventKind.LinkClosed:
                    if (connectionEvent.LinkId is { } closingLinkId)
                    {
                        RemoveLink(closingLinkId);
                    }
                    if (connectionEvent.SessionId is { } closingLinkSession &&
                        _sessions.TryGetValue(closingLinkSession, out var closingSession))
                    {
                        closingSession.Touch(now);
                    }
                    TouchConnection(connectionEvent.ConnectionId, now);
                    break;
            }
        }
    }

    internal NativeTrackedSnapshot Snapshot()
    {
        lock (_sync)
        {
            return new NativeTrackedSnapshot(
                [.. _connections.Values
                    .OrderBy(state => state.Id)
                    .Select(state => new NativeTrackedConnection(
                        state.Id, state.ContainerIdHash, state.StartedUtc, state.LastActivityUtc))],
                [.. _sessions.Values
                    .OrderBy(state => state.Id)
                    .Select(state => new NativeTrackedSession(
                        state.Id, state.ConnectionId, state.StartedUtc, state.LastActivityUtc))],
                [.. _links.Values
                    .OrderBy(state => state.Id)
                    .Select(state => new NativeTrackedLink(
                        state.Id, state.SessionId, state.ConnectionId, state.Role, state.EntityPath,
                        state.StartedUtc, state.LastActivityUtc, 0))],
                _omitted > 0);
        }
    }

    internal static string? SafePath(string? path)
    {
        if (path is null)
        {
            return null;
        }

        string value = path.StartsWith('/') ? path[1..] : path;
        return value.Length is > 0 and <= 513 &&
            value.All(character => char.IsAsciiLetterOrDigit(character) || character is '/' or '-' or '_' or '.' or '$')
            ? value
            : null;
    }

    private static string? SafeHash(string? hash) =>
        hash is { Length: > 0 and <= 64 } &&
        hash.All(character => char.IsAsciiHexDigit(character))
            ? hash
            : null;

    private void Add<T>(Dictionary<long, T> entries, long key, T value, int capacity)
    {
        if (entries.ContainsKey(key))
        {
            return;
        }

        if (entries.Count >= capacity)
        {
            _omitted++;
        }
        else
        {
            entries.Add(key, value);
        }
    }

    private void RemoveConnection(long connectionId)
    {
        if (!_connections.Remove(connectionId))
        {
            DecrementOmitted();
            return;
        }

        long[] sessionIds = [.. _sessions.Values
            .Where(session => session.ConnectionId == connectionId)
            .Select(session => session.Id)];
        foreach (long sessionId in sessionIds)
        {
            _sessions.Remove(sessionId);
            RemoveLinksForSession(sessionId);
        }
    }

    private void RemoveSession(long sessionId)
    {
        if (!_sessions.Remove(sessionId))
        {
            DecrementOmitted();
            return;
        }

        RemoveLinksForSession(sessionId);
    }

    private void RemoveLink(long linkId)
    {
        if (!_links.Remove(linkId))
        {
            DecrementOmitted();
        }
    }

    private void RemoveLinksForSession(long sessionId)
    {
        long[] linkIds = [.. _links.Values
            .Where(link => link.SessionId == sessionId)
            .Select(link => link.Id)];
        foreach (long linkId in linkIds)
        {
            _links.Remove(linkId);
        }
    }

    private void DecrementOmitted()
    {
        if (_omitted > 0)
        {
            _omitted--;
        }
    }

    private void TouchConnection(long connectionId, DateTimeOffset now)
    {
        if (_connections.TryGetValue(connectionId, out var connection))
        {
            connection.Touch(now);
        }
    }

    private abstract class TrackedState(long id, DateTimeOffset startedUtc)
    {
        public readonly long Id = id;
        public readonly DateTimeOffset StartedUtc = startedUtc;
        private long _lastActivityUtcTicks = startedUtc.UtcTicks;

        public DateTimeOffset LastActivityUtc => new(Interlocked.Read(ref _lastActivityUtcTicks), TimeSpan.Zero);

        public void Touch(DateTimeOffset now) => Interlocked.Exchange(ref _lastActivityUtcTicks, now.UtcTicks);
    }

    private sealed class ConnectionState(long id, string? containerIdHash, DateTimeOffset startedUtc)
        : TrackedState(id, startedUtc)
    {
        public readonly string? ContainerIdHash = containerIdHash;
    }

    private sealed class SessionState(long id, long connectionId, DateTimeOffset startedUtc)
        : TrackedState(id, startedUtc)
    {
        public readonly long ConnectionId = connectionId;
    }

    private sealed class LinkState(
        long id,
        long sessionId,
        long connectionId,
        string role,
        string? entityPath,
        DateTimeOffset startedUtc) : TrackedState(id, startedUtc)
    {
        public readonly long SessionId = sessionId;
        public readonly long ConnectionId = connectionId;
        public readonly string Role = role;
        public readonly string? EntityPath = entityPath;
    }

    internal sealed record NativeTrackedConnection(
        long Id, string? ContainerIdHash, DateTimeOffset StartedUtc, DateTimeOffset LastActivityUtc);

    internal sealed record NativeTrackedSession(
        long Id, long ConnectionId, DateTimeOffset StartedUtc, DateTimeOffset LastActivityUtc);

    internal sealed record NativeTrackedLink(
        long Id, long SessionId, long ConnectionId, string Role, string? EntityPath,
        DateTimeOffset StartedUtc, DateTimeOffset LastActivityUtc, long DeliveryCount);

    internal sealed record NativeTrackedSnapshot(
        IReadOnlyList<NativeTrackedConnection> Connections,
        IReadOnlyList<NativeTrackedSession> Sessions,
        IReadOnlyList<NativeTrackedLink> Links,
        bool IsTruncated);
}
