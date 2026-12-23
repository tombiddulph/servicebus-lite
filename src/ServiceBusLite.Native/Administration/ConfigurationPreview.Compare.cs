using System.Text.Json;

namespace ServiceBusLite.Administration;

internal sealed partial class ConfigurationPreview
{
    public IReadOnlyList<string> Compare(ReadOnlyMemory<byte> file)
    {
        var config = Parse(file);
        var (queues, topics) = store.ReadTopology();
        var liveQueues = queues.ToDictionary(q => q.Name, Names);
        var liveTopics = topics.ToDictionary(t => t.Name, Names);
        var differences = new List<string>();
        foreach (var queue in config.Queues)
        {
            if (liveTopics.ContainsKey(queue.Name))
            {
                differences.Add($"Queue {queue.Name}: name conflicts with a live topic.");
            }
            else if (!liveQueues.Remove(queue.Name, out var stored))
            {
                differences.Add($"Queue {queue.Name}: missing from broker.");
            }
            else if (!QueueMetadataStore.MatchesSeed(stored, queue))
            {
                var current = JsonSerializer.SerializeToElement(
                    ProjectQueue(stored).Properties, ConfigurationPreviewCompareJsonContext.Default.QueueProperties);
                var proposed = JsonSerializer.SerializeToElement(
                    queue.Properties, ConfigurationPreviewCompareJsonContext.Default.QueueProperties);
                var changed = current.EnumerateObject()
                    .Where(p => !JsonElement.DeepEquals(p.Value, proposed.GetProperty(p.Name)))
                    .Select(p => p.Name).ToArray();
                var settings = changed.Length == 0 ? "stored metadata" : string.Join(", ", changed);
                differences.Add($"Queue {queue.Name}: startup retains {settings} when the queue already exists.");
            }
        }
        foreach (var queue in liveQueues.Values)
        {
            differences.Add($"Queue {queue.Name}: missing from file. Existing stored queues are retained.");
        }

        foreach (var topic in config.Topics)
        {
            if (liveQueues.ContainsKey(topic.Name))
            {
                differences.Add($"Topic {topic.Name}: name conflicts with a live queue.");
            }

            if (!liveTopics.Remove(topic.Name, out var stored))
            {
                differences.Add($"Topic {topic.Name}: missing from broker.");
            }
            else
            {
                if (!stored.IsConfigurationOwned)
                {
                    differences.Add($"Topic {topic.Name}: ownership conflict. An admin-created topic in storage prevents startup.");
                }

                if (stored.Configuration.Properties != topic.Properties)
                {
                    differences.Add($"Topic {topic.Name}: settings differ.");
                }
            }

            var subscriptions = (stored?.Configuration.Subscriptions ?? []).ToDictionary(s => s.Name, Names);
            foreach (var sub in topic.Subscriptions)
            {
                var path = $"{Display(topic.Name)}/{Display(sub.Name)}";
                if (!subscriptions.Remove(sub.Name, out var live))
                {
                    differences.Add($"Subscription {path}: missing from broker.");
                }
                else if (live.Properties != sub.Properties)
                {
                    differences.Add($"Subscription {path}: settings differ.");
                }

                if (sub.Rules.Count == 0 && live is not { Rules.Count: 0, CreateDefaultRuleWhenEmpty: true })
                {
                    differences.Add($"Subscription {path}: empty or omitted rules enable the match-all $Default rule.");
                }

                var rules = (live?.Rules ?? []).ToDictionary(r => r.Name, Names);
                foreach (var rule in sub.Rules)
                {
                    if (!rules.Remove(rule.Name, out var existing))
                    {
                        differences.Add($"Rule {path}/{rule.Name}: missing from broker.");
                    }
                    else if (!JsonElement.DeepEquals(
                                 JsonSerializer.SerializeToElement(
                                     RuleProperties(existing), ConfigurationPreviewCompareJsonContext.Default.RuleProperties),
                                 JsonSerializer.SerializeToElement(
                                     RuleProperties(rule), ConfigurationPreviewCompareJsonContext.Default.RuleProperties)))
                    {
                        differences.Add($"Rule {path}/{rule.Name}: filter or action differs.");
                    }
                }
                foreach (var rule in rules.Values)
                {
                    differences.Add($"Rule {path}/{rule.Name}: missing from file.");
                }

                if (live is not null && rules.Count == 0 && live.Rules.Count == sub.Rules.Count &&
                    !live.Rules.Select(r => r.Name).SequenceEqual(sub.Rules.Select(r => r.Name), Names))
                {
                    differences.Add($"Subscription {path}: rule order differs.");
                }
            }
            foreach (var sub in subscriptions.Values)
            {
                differences.Add($"Subscription {topic.Name}/{sub.Name}: missing from file.");
            }
        }
        foreach (var topic in liveTopics.Values)
        {
            differences.Add($"Topic {topic.Name}: missing from file. " + (topic.IsConfigurationOwned
                ? "This configuration-owned topic would no longer be declared."
                : "Stored admin-created topics are retained."));
        }

        return differences;
    }

    // A single long parent name can otherwise be repeated for every child in a file.
    private static string Display(string name) => name.Length <= 260 ? name : name[..260] + "…";
}
