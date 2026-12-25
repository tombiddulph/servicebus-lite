using System.Text.Json;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Mcp.Tests;

/// <summary>
/// Read-only management snapshot used to prove diagnostic tool calls do not change delivery
/// counts, locks, messages, rules, topology or activity capture settings.
/// </summary>
internal static class BrokerStateSnapshot
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static async Task<string> CaptureAsync(DiagnosticFixture fixture,
        CancellationToken cancellationToken = default)
    {
        var reader = fixture.Reader;
        var entities = new List<EntitySummary>();
        entities.AddRange((await reader.ListEntitiesAsync(new(EntityKind.Queue, Limit: 100), cancellationToken)).Items);
        var topics = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Limit: 100), cancellationToken)).Items;
        entities.AddRange(topics);
        var subscriptions = new List<EntitySummary>();
        foreach (var topic in topics)
        {
            var page = await reader.ListEntitiesAsync(
                new(EntityKind.Subscription, topic.Id, Limit: 100), cancellationToken);
            subscriptions.AddRange(page.Items);
        }

        entities.AddRange(subscriptions);
        entities = [.. entities
            .OrderBy(entity => entity.Id.Kind)
            .ThenBy(entity => entity.Id.Topic, StringComparer.Ordinal)
            .ThenBy(entity => entity.Id.Name, StringComparer.Ordinal)];

        var counts = new SortedDictionary<string, CountSnapshot>(StringComparer.Ordinal);
        var messages = new SortedDictionary<string, IReadOnlyList<MessageSummary>>(StringComparer.Ordinal);
        foreach (var entity in entities)
        {
            var key = Key(entity.Id);
            var entityCounts = await reader.GetCountsAsync(entity.Id, cancellationToken);
            counts[key] = new CountSnapshot(entityCounts.Active, entityCounts.Locked, entityCounts.Deferred,
                entityCounts.Scheduled, entityCounts.DeadLetter);
            Subqueue[] subqueues = entity.Id.Kind == EntityKind.Topic
                ? [Subqueue.Main]
                : [Subqueue.Main, Subqueue.DeadLetter];
            foreach (var subqueue in subqueues)
            {
                var page = await reader.ListMessagesAsync(
                    new(entity.Id, subqueue, Limit: 100), cancellationToken);
                messages[$"{key}|{subqueue}"] = page.Items;
            }
        }

        var rules = new SortedDictionary<string, string[]>(StringComparer.Ordinal);
        foreach (var subscription in subscriptions)
        {
            var list = new List<string>();
            await foreach (var rule in fixture.Administration
                .GetRulesAsync(subscription.Id.Topic!, subscription.Id.Name, cancellationToken)
                .ConfigureAwait(false))
            {
                list.Add($"{rule.Name}|{DescribeFilter(rule.Filter)}|{DescribeAction(rule.Action)}");
            }

            rules[$"{subscription.Id.Topic}/{subscription.Id.Name}"] = [.. list.Order(StringComparer.Ordinal)];
        }

        var activity = (IActivityReader)fixture.Reader;
        var status = activity.GetActivityStatus();
        var activityPage = activity.ReadActivity(new(status.BrokerInstanceId, status.Latest));
        var snapshot = new
        {
            entities,
            counts,
            messages,
            rules,
            activityStatus = status,
            activityEvents = activityPage.Events
        };
        return JsonSerializer.Serialize(snapshot, JsonOptions);
    }

    private static string Key(EntityId id) =>
        $"{id.Kind}:{id.Topic ?? ""}:{id.Name}";

    private sealed record CountSnapshot(int Active, int Locked, int Deferred, int Scheduled, int DeadLetter);

    private static string DescribeFilter(RuleFilter filter) => filter switch
    {
        SqlRuleFilter sql => "sql:" + sql.SqlExpression,
        CorrelationRuleFilter correlation => "correlation:" + JsonSerializer.Serialize(new
        {
            correlation.CorrelationId,
            correlation.ContentType,
            correlation.Subject,
            correlation.MessageId,
            correlation.ReplyTo,
            correlation.ReplyToSessionId,
            correlation.SessionId,
            correlation.To,
            correlation.ApplicationProperties
        }, JsonOptions),
        _ => filter.ToString() ?? filter.GetType().Name
    };

    private static string DescribeAction(RuleAction? action) => action switch
    {
        null => "",
        SqlRuleAction sql => "sql:" + sql.SqlExpression,
        _ => action.ToString() ?? action.GetType().Name
    };
}
