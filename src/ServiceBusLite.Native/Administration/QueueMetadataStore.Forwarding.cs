using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Configuration;

namespace ServiceBusLite.Administration;

public sealed partial class QueueMetadataStore
{
    private static void ValidateForwardingTopology(IEnumerable<QueueMetadata> queues, IEnumerable<TopicMetadata> topics)
    {
        var nodes = new List<ForwardingNode>();
        var queueList = queues.ToList();
        var topicList = topics.ToList();
        foreach (var queue in queueList)
        {
            nodes.Add(new(queue.Name, ReadQueueForwardLinks(queue)));
        }

        foreach (var topic in topicList)
        {
            nodes.Add(new(topic.Name, ReadSubscriptionForwardLinks(topic)));
        }

        ValidateForwardingNodes(nodes);
    }

    private void ValidateNewQueueForwarding(QueueMetadata queue)
    {
        // Adding a distinct name can only introduce missing targets or cycles reachable from it.
        // A sink needs no existing descriptions. For a forwarder, follow both kinds of links,
        // including subscriptions and any persisted references back to the new name.
        var links = ReadQueueForwardLinks(queue);
        if (links.Count == 0)
        {
            return;
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { queue.Name };
        var nodes = new List<ForwardingNode> { new(queue.Name, links) };
        for (var index = 0; index < nodes.Count; index++)
        {
            foreach (var link in nodes[index].Links)
            {
                if (!seen.Add(link.Target))
                {
                    continue;
                }

                if (_topics.TryGetValue(link.Target, out var topic))
                {
                    nodes.Add(new(topic.Name, ReadSubscriptionForwardLinks(topic)));
                }
                else if (Get(link.Target) is { } target)
                {
                    nodes.Add(new(target.Name, ReadQueueForwardLinks(target)));
                }
                // Leave missing nodes absent so the shared validator reports the source and property.
            }
        }
        ValidateForwardingNodes(nodes);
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

    private void ValidateForwardingWith(QueueMetadata? queue = null, string? removeQueue = null,
        TopicMetadata? topic = null, string? removeTopic = null)
    {
        var queues = GetAll()
            .Where(item => !NameEquals(item.Name, removeQueue) && !NameEquals(item.Name, queue?.Name))
            .ToList();
        if (queue is not null)
        {
            queues.Add(queue);
        }

        var topics = _topics.Values
            .Where(item => !NameEquals(item.Name, removeTopic) && !NameEquals(item.Name, topic?.Name))
            .ToList();
        if (topic is not null)
        {
            topics.Add(topic);
        }

        ValidateForwardingTopology(queues, topics);
    }

    internal HashSet<string> GetForwardingTargets()
    {
        lock (_gate)
        {
            var targets = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var queue in GetAll())
            {
                AddTargets(queue.Name, ReadQueueForwardLinks(queue));
            }
            foreach (var topic in _topics.Values)
            {
                AddTargets(topic.Name, ReadSubscriptionForwardLinks(topic));
            }
            return targets;

            void AddTargets(string source, List<ForwardingLink> links)
            {
                foreach (var link in links)
                {
                    if (!NameEquals(source, link.Target))
                    {
                        targets.Add(link.Target);
                    }
                }
            }
        }
    }

    private static bool HasInboundForwardingCore(
        IEnumerable<QueueMetadata> queues,
        IEnumerable<TopicMetadata> topics,
        string target)
    {
        foreach (var queue in queues)
        {
            if (NameEquals(queue.Name, target))
            {
                continue;
            }

            foreach (var link in ReadQueueForwardLinks(queue))
            {
                if (NameEquals(link.Target, target))
                {
                    return true;
                }
            }
        }

        foreach (var topic in topics)
        {
            if (NameEquals(topic.Name, target))
            {
                continue;
            }

            foreach (var link in ReadSubscriptionForwardLinks(topic))
            {
                if (NameEquals(link.Target, target))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static void RejectInboundForwarding(IEnumerable<QueueMetadata> queues, IEnumerable<TopicMetadata> topics,
        string target, string sourceKind)
    {
        foreach (var queue in queues)
        {
            if (NameEquals(queue.Name, target))
            {
                continue;
            }

            foreach (var link in ReadQueueForwardLinks(queue))
            {
                if (NameEquals(link.Target, target))
                {
                    throw new InvalidOperationException(
                        $"{sourceKind} '{target}' is the forwarding target of queue '{queue.Name}' ({link.Property}).");
                }
            }
        }
        foreach (var topic in topics)
        {
            if (NameEquals(topic.Name, target))
            {
                continue;
            }

            foreach (var link in ReadSubscriptionForwardLinks(topic))
            {
                if (NameEquals(link.Target, target))
                {
                    throw new InvalidOperationException(
                        $"{sourceKind} '{target}' is the forwarding target of topic '{topic.Name}' ({link.Property}).");
                }
            }
        }
    }

    private static List<ForwardingLink> ReadQueueForwardLinks(QueueMetadata metadata)
    {
        XElement? root;
        try
        {
            using var reader = XmlReader.Create(new StringReader(metadata.DescriptionXml), new XmlReaderSettings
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
        var forwardTo = ParseTarget(ElementValue(root, "ForwardTo"), $"queue '{metadata.Name}' ForwardTo");
        if (forwardTo is not null)
        {
            links.Add(new(forwardTo, "ForwardTo"));
        }

        var deadLetter = ParseTarget(ElementValue(root, "ForwardDeadLetteredMessagesTo"),
            $"queue '{metadata.Name}' ForwardDeadLetteredMessagesTo");
        if (deadLetter is not null)
        {
            links.Add(new(deadLetter, "ForwardDeadLetteredMessagesTo"));
        }

        return links;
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
