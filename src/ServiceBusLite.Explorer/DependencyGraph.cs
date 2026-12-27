using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

/// <summary>A read-only projection: links describe attachment, not successful application processing.</summary>
public static class DependencyGraph
{
    public sealed record Edge(string From, string To, string Kind, string State, string Detail);

    public static IReadOnlyList<Edge> Build(
        IReadOnlyList<EntitySummary> entities,
        ConnectionActivity? activity,
        DateTimeOffset now
    )
    {
        var edges = new List<Edge>();
        foreach (var entity in entities)
        {
            string path = Path(entity.Id);
            if (entity.Id.Kind == EntityKind.Subscription && entity.Id.Topic is { } topic)
            {
                edges.Add(
                    new(
                        topic,
                        path,
                        "Subscription",
                        "Configured",
                        "Routing depends on subscription rules"
                    )
                );
            }
            if (!string.IsNullOrEmpty(entity.ForwardTo))
            {
                edges.Add(new(path, entity.ForwardTo, "Forward", "Configured", "Forwarding route"));
            }
            if (!string.IsNullOrEmpty(entity.ForwardDeadLetteredMessagesTo))
            {
                edges.Add(
                    new(
                        path + " / dead-letter",
                        entity.ForwardDeadLetteredMessagesTo,
                        "Dead-letter forward",
                        "Configured",
                        "Dead-letter forwarding route"
                    )
                );
            }
        }

        if (activity is not null)
        {
            var labels = activity.Connections.ToDictionary(c => c.Id, c => c.DisplayLabel);
            foreach (var link in activity.Links)
            {
                if (link.EntityPath is not { Length: > 0 } path)
                {
                    continue;
                }
                string client = link.ConnectionId is { } id
                    ? labels.TryGetValue(id, out var label) && label is not null
                        ? $"{label} (client {id})"
                        : $"Anonymous client {id}"
                    : $"Anonymous link {link.Id}";
                bool receiver = string.Equals(
                    link.Role,
                    "Receiver",
                    StringComparison.OrdinalIgnoreCase
                );
                string state =
                    link.DeliveryCount > 0
                    && link.LastActivityUtc <= now
                    && now - link.LastActivityUtc <= TimeSpan.FromMinutes(5)
                        ? "Attached · recent activity"
                        : "Attached";
                edges.Add(
                    new(
                        receiver ? path : client,
                        receiver ? client : path,
                        receiver ? "Receiver" : "Sender",
                        state,
                        $"Link {link.Id}; {link.DeliveryCount} observed deliveries; "
                            + $"session: {(link.IsSession is null ? "unavailable" : link.IsSession.Value ? "yes" : "no")}; "
                            + $"credit: {link.Credit?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "unavailable"}"
                    )
                );
            }
        }
        return edges;
    }

    public static string Path(EntityId id) =>
        id.Kind == EntityKind.Subscription ? $"{id.Topic}/Subscriptions/{id.Name}" : id.Name;

    public static bool Matches(Edge edge, string? filter) =>
        string.IsNullOrWhiteSpace(filter)
        || edge.From.Contains(filter, StringComparison.OrdinalIgnoreCase)
        || edge.To.Contains(filter, StringComparison.OrdinalIgnoreCase)
        || edge.Kind.Contains(filter, StringComparison.OrdinalIgnoreCase)
        || edge.State.Contains(filter, StringComparison.OrdinalIgnoreCase);
}
