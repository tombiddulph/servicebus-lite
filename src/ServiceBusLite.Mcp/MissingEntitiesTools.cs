using System.ComponentModel;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;

namespace ServiceBusLite.Mcp;

internal sealed partial class DiagnosticTools
{
    [McpServerTool(Name = "get_missing_entities", Title = "Get missing entities",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Returns a bounded list of entity-not-found failures observed by the local broker during " +
        "administration requests and AMQP link attachments, grouped by operation, entity type and sanitized " +
        "target with first seen, last seen, count and resolved status. Authorization failures are excluded " +
        "and missing entities are never created automatically. Read-only.")]
    public Task<CallToolResult> GetMissingEntitiesAsync(
        [Description("When true (default), includes entries marked resolved after their target entity appeared. Set false to show only currently missing entities.")]
        bool includeResolved = true,
        [Description("Maximum number of items to return (1 to 50). Defaults to 50.")]
        int limit = 50,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var pageSize = PageSize(limit);
            var snapshot = await Task.Run(() => client.GetMissingEntities(), ct).ConfigureAwait(false);
            var unresolvedCount = snapshot.Items.Count(item => !item.Resolved);
            var filtered = includeResolved
                ? snapshot.Items
                : [.. snapshot.Items.Where(item => !item.Resolved)];
            var mapped = filtered.Select(ObservationMissingEntity).ToArray();
            var included = Math.Min(pageSize, mapped.Length);

            object Build(int count) => new
            {
                capacity = snapshot.Capacity,
                isTruncated = snapshot.IsTruncated || count < mapped.Length,
                totalCount = filtered.Count,
                unresolvedCount,
                items = mapped.Take(count).ToArray()
            };

            var result = Build(included);
            while (included > 0 && !Fits(result))
            {
                ct.ThrowIfCancellationRequested();
                included--;
                result = Build(included);
            }

            return result;
        }, cancellationToken);
    }

    private static object ObservationMissingEntity(MissingEntityReport item) => new
    {
        operation = item.Operation.ToString(),
        entityType = item.EntityType.ToString(),
        target = item.Target,
        firstSeenUtc = ObservationUtc(item.FirstSeenUtc),
        lastSeenUtc = ObservationUtc(item.LastSeenUtc),
        count = item.Count,
        resolved = item.Resolved,
        resolvedAtUtc = item.ResolvedAtUtc is { } resolvedAt ? ObservationUtc(resolvedAt) : null
    };
}
