using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

// A validated request token identifies one automation interaction. No session ID enters a URL.
internal sealed class ReceiveSessions(IManagementReceiver receiver) : IDisposable
{
    public sealed record Interaction(IReceiveSession Receiver, IRemovalSession? Removal);
    private readonly Dictionary<string, (Interaction Session, long LastUsed)> _owners = [];
    private readonly Lock _gate = new();

    public Interaction For(HttpContext context)
    {
        var owner = context.Request.Headers["RequestVerificationToken"].ToString();
        if (owner.Length == 0)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Missing owner.");
        }

        lock (_gate)
        {
            var now = Environment.TickCount64;
            foreach (var (key, entry) in _owners)
            {
                if (now - entry.LastUsed < 600_000)
                {
                    continue;
                }

                entry.Session.Receiver.Dispose();
                _owners.Remove(key);
            }
            if (!_owners.TryGetValue(owner, out var current) && _owners.Count >= 64)
            {
                throw new ManagementException(ManagementError.Busy, "Too many receiving sessions.");
            }

            var session = current.Session ?? new Interaction(receiver.CreateSession(),
                (receiver as IMessageRemoval)?.CreateRemovalSession());
            _owners[owner] = (session, now);
            return session;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            foreach (var entry in _owners.Values)
            {
                entry.Session.Receiver.Dispose();
            }

            _owners.Clear();
        }
    }
}
