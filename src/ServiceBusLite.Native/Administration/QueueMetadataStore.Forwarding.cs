using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Configuration;

namespace ServiceBusLite.Administration;

public sealed partial class QueueMetadataStore
{
    private readonly record struct ForwardingEntry(
        string Name,
        bool IsTopic,
        IReadOnlyList<ForwardingLink> Links);

    private readonly record struct InboundForwardingRef(
        string SourceName,
        bool IsTopic,
        string Property);

    private readonly Dictionary<string, ForwardingEntry> _forwardingBySource =
        [with(StringComparer.OrdinalIgnoreCase)];

    private readonly Dictionary<string, List<InboundForwardingRef>> _inboundForwarding =
        [with(StringComparer.OrdinalIgnoreCase)];

    private void LoadForwardingIndex()
    {
        _forwardingBySource.Clear();
        _inboundForwarding.Clear();

        using (var command = _connection.CreateCommand())
        {
            command.CommandText = "SELECT name, description_xml FROM queue_metadata;";
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var name = reader.GetString(0);
                var descriptionXml = reader.GetString(1);
                SetForwardingEntry(name, isTopic: false, ReadQueueForwardLinksLenient(name, descriptionXml));
            }
        }

        foreach (var topic in _topics.Values)
        {
            SetForwardingEntry(topic.Name, isTopic: true, ReadSubscriptionForwardLinksLenient(topic));
        }
    }

    private void RebuildForwardingIndex(
        IReadOnlyList<MetadataQueueSnapshot> queues,
        IEnumerable<TopicMetadata> topics)
    {
        _forwardingBySource.Clear();
        _inboundForwarding.Clear();

        foreach (var queue in queues)
        {
            SetForwardingEntry(
                queue.Name,
                isTopic: false,
                ReadQueueForwardLinksLenient(queue.Name, queue.DescriptionXml));
        }

        foreach (var topic in topics)
        {
            SetForwardingEntry(topic.Name, isTopic: true, ReadSubscriptionForwardLinksLenient(topic));
        }
    }

    private void SetForwardingEntry(string name, bool isTopic, IReadOnlyList<ForwardingLink> links)
    {
        if (_forwardingBySource.TryGetValue(name, out var previous))
        {
            RemoveInboundLinks(previous.Name, previous.Links);
        }

        _forwardingBySource[name] = new ForwardingEntry(name, isTopic, links);
        AddInboundLinks(name, isTopic, links);
    }

    private void RemoveForwardingEntry(string name)
    {
        if (_forwardingBySource.Remove(name, out var previous))
        {
            RemoveInboundLinks(previous.Name, previous.Links);
        }
    }

    private void AddInboundLinks(string sourceName, bool isTopic, IReadOnlyList<ForwardingLink> links)
    {
        for (var index = 0; index < links.Count; index++)
        {
            var link = links[index];
            if (NameEquals(sourceName, link.Target))
            {
                continue;
            }

            if (!_inboundForwarding.TryGetValue(link.Target, out var inbound))
            {
                inbound = [];
                _inboundForwarding[link.Target] = inbound;
            }

            inbound.Add(new InboundForwardingRef(sourceName, isTopic, link.Property));
        }
    }

    private void RemoveInboundLinks(string sourceName, IReadOnlyList<ForwardingLink> links)
    {
        for (var index = 0; index < links.Count; index++)
        {
            var link = links[index];
            if (NameEquals(sourceName, link.Target))
            {
                continue;
            }

            if (!_inboundForwarding.TryGetValue(link.Target, out var inbound))
            {
                continue;
            }

            for (var i = inbound.Count - 1; i >= 0; i--)
            {
                if (NameEquals(inbound[i].SourceName, sourceName))
                {
                    inbound.RemoveAt(i);
                }
            }

            if (inbound.Count == 0)
            {
                _inboundForwarding.Remove(link.Target);
            }
        }
    }

    private IReadOnlyList<ForwardingLink> GetCachedQueueForwardLinks(QueueMetadata queue) =>
        _forwardingBySource.TryGetValue(queue.Name, out var entry) && !entry.IsTopic
            ? entry.Links
            : ReadQueueForwardLinks(queue);

    private IReadOnlyList<ForwardingLink> GetCachedTopicForwardLinks(TopicMetadata topic) =>
        _forwardingBySource.TryGetValue(topic.Name, out var entry) && entry.IsTopic
            ? entry.Links
            : ReadSubscriptionForwardLinks(topic);

    private static void ValidateForwardingTopology(IEnumerable<QueueMetadata> queues, IEnumerable<TopicMetadata> topics)
    {
        var nodes = new List<ForwardingNode>();
        foreach (var queue in queues)
        {
            nodes.Add(new(queue.Name, ReadQueueForwardLinks(queue)));
        }

        foreach (var topic in topics)
        {
            nodes.Add(new(topic.Name, ReadSubscriptionForwardLinks(topic)));
        }

        ValidateForwardingNodes(nodes);
    }

    private void ValidateEntityForwardingUpdate(string entityName, List<ForwardingLink> links)
    {
        // Adding or updating a single entity can only introduce missing targets or
        // cycles reachable from it. Skip graph traversal when the entity has no
        // outbound links or when its link set is unchanged and all targets exist.
        if (links.Count == 0 || CanSkipForwardingValidation(entityName, links))
        {
            return;
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { entityName };
        var nodes = new List<ForwardingNode> { new(entityName, links) };
        for (var index = 0; index < nodes.Count; index++)
        {
            foreach (var link in nodes[index].Links)
            {
                if (!seen.Add(link.Target))
                {
                    continue;
                }

                if (_forwardingBySource.TryGetValue(link.Target, out var target))
                {
                    nodes.Add(new(target.Name, target.Links));
                }
                // Leave missing nodes absent so the shared validator reports the source and property.
            }
        }

        ValidateForwardingNodes(nodes);
    }

    private bool CanSkipForwardingValidation(string entityName, List<ForwardingLink> links)
    {
        if (!_forwardingBySource.TryGetValue(entityName, out var existing) ||
            !LinksEqual(existing.Links, links))
        {
            return false;
        }

        for (var index = 0; index < links.Count; index++)
        {
            if (!_forwardingBySource.ContainsKey(links[index].Target))
            {
                return false;
            }
        }

        return true;
    }

    private static bool LinksEqual(IReadOnlyList<ForwardingLink> left, List<ForwardingLink> right)
    {
        if (left.Count != right.Count)
        {
            return false;
        }

        for (var index = 0; index < left.Count; index++)
        {
            if (!NameEquals(left[index].Target, right[index].Target) ||
                !string.Equals(left[index].Property, right[index].Property, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static void ValidateForwardingNodes(List<ForwardingNode> nodes)
    {
        if (ForwardingValidator.FindProblem(nodes) is { } problem)
        {
            if (problem.IsCycle)
            {
                throw new ArgumentException(
                    $"Forwarding cycle detected at '{problem.SourceName}' ({problem.Property}): " +
                    $"{string.Join(" -> ", problem.Cycle)}.");
            }
            throw new ArgumentException(
                $"Forwarding target '{problem.Target}' was not found in this namespace " +
                $"(at '{problem.SourceName}' {problem.Property}).");
        }
    }

    internal HashSet<string> GetForwardingTargets()
    {
        lock (_gate)
        {
            return new HashSet<string>(_inboundForwarding.Keys, StringComparer.OrdinalIgnoreCase);
        }
    }

    internal bool HasInboundForwarding(string target)
    {
        lock (_gate)
        {
            return _inboundForwarding.ContainsKey(target);
        }
    }

    private void RejectInboundForwarding(string target, string sourceKind)
    {
        if (!_inboundForwarding.TryGetValue(target, out var inbound) || inbound.Count == 0)
        {
            return;
        }

        // Preserve queue-before-topic reporting order.
        InboundForwardingRef chosen = inbound[0];
        if (chosen.IsTopic)
        {
            for (var index = 1; index < inbound.Count; index++)
            {
                if (!inbound[index].IsTopic)
                {
                    chosen = inbound[index];
                    break;
                }
            }
        }

        var kind = chosen.IsTopic ? "topic" : "queue";
        throw new InvalidOperationException(
            $"{sourceKind} '{target}' is the forwarding target of {kind} '{chosen.SourceName}' ({chosen.Property}).");
    }

    private static List<ForwardingLink> ReadQueueForwardLinks(QueueMetadata metadata) =>
        ReadQueueForwardLinks(metadata.Name, metadata.DescriptionXml);

    private static List<ForwardingLink> ReadQueueForwardLinks(string name, string descriptionXml)
    {
        XElement? root;
        try
        {
            using var reader = XmlReader.Create(new StringReader(descriptionXml), new XmlReaderSettings
            {
                DtdProcessing = DtdProcessing.Prohibit,
                XmlResolver = null
            });
            root = XDocument.Load(reader, LoadOptions.None).Root;
        }
        catch (XmlException)
        {
            return [];
        }
        if (root is null)
        {
            return [];
        }

        var links = new List<ForwardingLink>();
        var forwardTo = ParseTarget(ElementValue(root, "ForwardTo"), $"queue '{name}' ForwardTo");
        if (forwardTo is not null)
        {
            links.Add(new(forwardTo, "ForwardTo"));
        }

        var deadLetter = ParseTarget(ElementValue(root, "ForwardDeadLetteredMessagesTo"),
            $"queue '{name}' ForwardDeadLetteredMessagesTo");
        if (deadLetter is not null)
        {
            links.Add(new(deadLetter, "ForwardDeadLetteredMessagesTo"));
        }

        return links;
    }

    private static List<ForwardingLink> ReadQueueForwardLinksLenient(string name, string descriptionXml)
    {
        try
        {
            return ReadQueueForwardLinks(name, descriptionXml);
        }
        catch (ArgumentException)
        {
            return [];
        }
    }

    private static List<ForwardingLink> ReadSubscriptionForwardLinks(TopicMetadata topic)
    {
        var links = new List<ForwardingLink>();
        for (var index = 0; index < topic.Configuration.Subscriptions.Count; index++)
        {
            var subscription = topic.Configuration.Subscriptions[index];
            var path = $"topic '{topic.Name}' subscription '{subscription.Name}'";
            var forwardTo = ParseTarget(subscription.Properties.ForwardTo, $"{path} ForwardTo");
            if (forwardTo is not null)
            {
                links.Add(new(forwardTo, $"Subscriptions[{index}].Properties.ForwardTo"));
            }

            var deadLetter = ParseTarget(subscription.Properties.ForwardDeadLetteredMessagesTo,
                $"{path} ForwardDeadLetteredMessagesTo");
            if (deadLetter is not null)
            {
                links.Add(new(deadLetter, $"Subscriptions[{index}].Properties.ForwardDeadLetteredMessagesTo"));
            }
        }
        return links;
    }

    private static List<ForwardingLink> ReadSubscriptionForwardLinksLenient(TopicMetadata topic)
    {
        try
        {
            return ReadSubscriptionForwardLinks(topic);
        }
        catch (ArgumentException)
        {
            return [];
        }
    }

    private static string? ElementValue(XElement root, string localName) =>
        root.Elements().FirstOrDefault(element =>
            element.Name.LocalName == localName &&
            (element.Name.Namespace == ServiceBusNamespace || element.Name.Namespace == XNamespace.None))?.Value;

    private static string? ParseTarget(string? value, string context)
    {
        var target = ForwardingTarget.Parse(value, out var error);
        if (error is not null)
        {
            throw new ArgumentException($"Invalid forwarding target for {context}: {error}");
        }

        return target;
    }

    private static bool NameEquals(string? left, string? right) =>
        left is not null && right is not null && left.Equals(right, StringComparison.OrdinalIgnoreCase);
}
