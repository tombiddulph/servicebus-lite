using System.ComponentModel;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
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
        "and missing entities are never created automatically. Follow nextCursor until null. Read-only.")]
    public Task<CallToolResult> GetMissingEntitiesAsync(
        [Description("When true (default), includes entries marked resolved after their target entity appeared. Set false to show only currently missing entities.")]
        bool includeResolved = true,
        [Description("Maximum number of items to return (1 to 50). Defaults to 50.")]
        int limit = 50,
        [Description("Opaque nextCursor from the previous page with the same includeResolved setting. Restart without it if the snapshot changes.")]
        string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var pageSize = PageSize(limit);
            var snapshot = await client.GetMissingEntitiesAsync(ct).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();

            // Keep broker order. Bind the offset to all retained reports (including counts and
            // resolutions) without caching targets or assuming the broker has a revision number.
            var fingerprint = Convert.ToHexString(
                SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(snapshot)));
            var scope = $"get_missing_entities:{includeResolved}:{fingerprint}";
            var position = Resume(scope, cursor);
            var offset = position is null ? 0 : int.Parse(position, CultureInfo.InvariantCulture);
            var unresolvedCount = snapshot.Items.Count(item => !item.Resolved);
            var filtered = includeResolved
                ? snapshot.Items
                : [.. snapshot.Items.Where(item => !item.Resolved)];
            var mapped = filtered
                .Skip(offset)
                .Take(pageSize)
                .Select(ObservationMissingEntity)
                .ToArray();

            object Build(int count, string? nextCursor) => new
            {
                capacity = snapshot.Capacity,
                historyTruncated = snapshot.IsTruncated,
                isTruncated = snapshot.IsTruncated || nextCursor is not null,
                totalCount = filtered.Count,
                unresolvedCount,
                items = mapped.Take(count).ToArray(),
                nextCursor
            };

            // Probe the full page first, then bisect oversized pages. Register only the final cursor.
            var included = mapped.Length;
            // Always make progress; SuccessResult enforces the hard cap even for a single item.
            var low = Math.Min(1, included);
            var high = included;
            while (low < high)
            {
                ct.ThrowIfCancellationRequested();
                var more = offset + included < filtered.Count;
                if (Fits(Build(included, more ? ObservationCursorPlaceholder : null)))
                {
                    low = included;
                }
                else
                {
                    high = included - 1;
                }
                included = (low + high + 1) / 2;
            }

            ct.ThrowIfCancellationRequested();
            var next = offset + included;
            var nextCursor = next < filtered.Count ? Continue(scope, next.ToString(CultureInfo.InvariantCulture)) : null;
            return Build(included, nextCursor);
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
