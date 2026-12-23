using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader : IActivityReader, IActivityCapture
    {
        private long _lastPosition;

        public ActivityStatus GetActivityStatus()
        {
            var history = host.History;
            var cursor = new DiagnosticCursor(history.BrokerInstanceId, Interlocked.Read(ref _lastPosition));
            // Bound catch-up even if producers continuously fill the 10,000-event ring.
            for (int i = 0; i < 40; i++)
            {
                var page = history.ReadAfter(cursor, 256);
                cursor = page.Next;
                if (page.Events.Count < 256)
                {
                    break;
                }
            }
            Interlocked.Exchange(ref _lastPosition, cursor.Position);
            var head = history.ReadAfter(limit: 1);
            var missing = head.Gap?.Last ?? 0;
            var budget = history.BodyByteBudget;
            return new(history.BrokerInstanceId, Math.Max(cursor.Position, missing), missing, head.Enabled,
                budget > 0, budget > 0 ? budget : DiagnosticHistory.MaxBodyByteBudget);
        }

        public ActivityPage ReadActivity(ActivityQuery query)
        {
            if (query is null || query.Through < 0 || query.Entity is not { Length: <= 512 } ||
                query.Result is not { Length: <= 32 } || query.Id is not { Length: <= 128 })
            {
                throw Invalid();
            }

            var history = host.History;
            if (query.BrokerInstanceId != history.BrokerInstanceId)
            {
                throw new ManagementException(ManagementError.StaleTarget, "Broker restarted. Refresh activity.");
            }

            var rows = new List<ActivityEvent>();
            var end = query.Through;
            while (end > 0)
            {
                var start = Math.Max(0, end - 256);
                DiagnosticPage page;
                try
                {
                    page = history.ReadAfter(new(history.BrokerInstanceId, start), (int)(end - start));
                }
                catch (ArgumentOutOfRangeException) { throw Invalid(); }
                if (page.Next.Position < end)
                {
                    throw Invalid();
                }

                for (int i = page.Events.Count - 1; i >= 0; i--)
                {
                    var e = page.Events[i];
                    var m = e.Message;
                    // A gap advances ReadAfter past expired positions, possibly beyond a paused view.
                    if (e.Cursor.Position > end)
                    {
                        continue;
                    }

                    if (query.Publication is { } root && (m.ParentInstanceId ?? m.InstanceId) != root)
                    {
                        continue;
                    }

                    var result = e.Kind.ToString();
                    if (!Matches(e.EntityPath, query.Entity) || !Matches(result, query.Result) ||
                        !(Matches(m.MessageId, query.Id) || Matches(m.CorrelationId, query.Id)))
                    {
                        continue;
                    }

                    if (rows.Count == 100)
                    {
                        return new(rows, e.Cursor.Position);
                    }

                    rows.Add(new(e.Cursor.Position, e.TimestampUtc, result, e.EntityPath, e.SequenceNumber,
                        e.DeliveryAttempt, e.RuleName, m.InstanceId, m.ParentInstanceId, m.MessageId,
                        m.CorrelationId, e.CapturedBodyBytes));
                }
                if (page.Gap is not null)
                {
                    break;
                }

                end = start;
            }
            return new(rows, null);

            static bool Matches(string? value, string filter) =>
                filter.Length == 0 || value?.Contains(filter, StringComparison.OrdinalIgnoreCase) == true;
        }

        public ConnectionActivity GetConnections()
        {
            var snapshot = host.GetAmqpSnapshot();
            var sessions = snapshot.Sessions.ToDictionary(s => s.Id, s => (long?)s.ConnectionId);
            return new([.. snapshot.Connections.Select(c => new ActivityConnection(c.Id, c.ContainerIdHash,
                    c.StartedUtc, c.LastActivityUtc))], sessions.Count,
                [.. snapshot.Links.Select(l => new ActivityLink(l.Id, sessions.GetValueOrDefault(l.AmqpSessionId),
                    l.AmqpSessionId, l.Role, l.EntityPath, l.LastActivityUtc, l.DeliveryCount))],
                snapshot.IsTruncated);
        }

        public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position)
        {
            var history = host.History;
            return brokerInstanceId == history.BrokerInstanceId ? history.ReadBody(new(brokerInstanceId, position)) : null;
        }

        public void SetCapture(bool enabled) => host.History.Enabled = enabled;
        public void SetBodyCapture(bool enabled) => host.History.CaptureBodies = enabled;
        public void ClearHistory() => host.History.Clear();
    }
}
