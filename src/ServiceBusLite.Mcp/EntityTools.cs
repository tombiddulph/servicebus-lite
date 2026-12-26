using System.ComponentModel;
using System.Globalization;
using System.Text.Json;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal sealed partial class DiagnosticTools
{
    private const int MaxEntityNameLength = 260;
    private const int MaxEntitySearchLength = 512;
    private const int MaxEntityCursorLength = 2048;

    // Leave room in the size check for the opaque token produced by Continue.
    private static readonly string EntityCursorPlaceholder = new('c', 256);
    private static readonly JsonSerializerOptions EntityPositionJsonOptions = new(JsonSerializerDefaults.Web);

    [McpServerTool(Name = "list_entities", Title = "List entities",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Lists a bounded page of queues, topics or subscriptions (subscriptions require a parent " +
        "topic). Returns entity identifiers, ownership and permission flags, settings and nextCursor. " +
        "Names are resolved against the current broker namespace and parent topic instance. Read-only.")]
    public Task<CallToolResult> ListEntitiesAsync(
        [Description("Entity kind: Queue, Topic or Subscription.")] string kind,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        [Description("Optional case-insensitive entity name substring filter.")] string? search = null,
        [Description("Page size from 1 to 50. Defaults to 10.")] int limit = 10,
        [Description("Opaque cursor from a previous list_entities result.")] string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var targetKind = ParseEntityKind(kind);
            ValidateEntityTopic(targetKind, topic);
            var searchFilter = ValidateEntitySearch(search);
            ValidateEntityCursor(cursor);
            var pageSize = PageSize(limit);

            EntityId? parentTopic = null;
            if (targetKind == EntityKind.Subscription)
            {
                parentTopic = await ResolveAsync(client, nameof(EntityKind.Topic), topic!, null, ct)
                    .ConfigureAwait(false);
            }

            var scope = JsonSerializer.Serialize(new
            {
                tool = "list_entities",
                filters = new
                {
                    kind = targetKind.ToString(),
                    topic = parentTopic?.Name,
                    search = searchFilter
                },
                parent = parentTopic is null ? null : new
                {
                    kind = parentTopic.Kind.ToString(),
                    name = parentTopic.Name,
                    instanceId = parentTopic.InstanceId
                }
            });
            var position = EntityResumePosition(Resume(scope, cursor), cursor);

            var requested = pageSize;
            var continuation = position?.Continuation;
            var pendingSkip = position?.Skip ?? 0;
            var fetchLimit = position?.PageSize ?? requested;
            var placed = new List<PlacedEntity>(requested);
            EntityPosition? afterCollected = null;

            while (true)
            {
                ct.ThrowIfCancellationRequested();
                var query = new EntityQuery(targetKind, parentTopic, searchFilter, continuation, fetchLimit);
                var page = await client.ListEntitiesAsync(query, ct).ConfigureAwait(false);
                var pageBase = continuation;
                var start = Math.Min(pendingSkip, page.Items.Count);
                pendingSkip = 0;
                var available = page.Items.Count - start;
                var take = Math.Min(available, requested - placed.Count);
                for (var index = 0; index < take; index++)
                {
                    placed.Add(new(page.Items[start + index], pageBase, start + index, fetchLimit));
                }

                if (take < available)
                {
                    afterCollected = new(pageBase, start + take, fetchLimit);
                    break;
                }

                if (page.Continuation is null)
                {
                    afterCollected = null;
                    break;
                }

                if (placed.Count == requested)
                {
                    afterCollected = new(page.Continuation, 0, requested);
                    break;
                }

                continuation = page.Continuation;
                fetchLimit = requested;
            }

            var items = placed.Select(entry => EntityItem(entry.Entity)).ToArray();
            string? NextPosition(int included) => included < placed.Count
                ? EntityPositionJson(new(placed[included].Continuation, placed[included].Skip,
                    placed[included].PageSize))
                : afterCollected is { } after
                    ? EntityPositionJson(after)
                    : null;

            var count = items.Length;
            while (count > 0)
            {
                var nextPosition = NextPosition(count);
                var candidate = new
                {
                    items = items.Take(count).ToArray(),
                    nextCursor = nextPosition is null ? null : EntityCursorPlaceholder
                };
                if (Fits(candidate))
                {
                    break;
                }

                count--;
            }

            // Always make forward progress when at least one item exists.
            if (count == 0 && items.Length > 0)
            {
                count = 1;
            }

            while (true)
            {
                var nextPosition = NextPosition(count);
                var nextCursor = nextPosition is null ? null : Continue(scope, nextPosition);
                var result = new { items = items.Take(count).ToArray(), nextCursor };
                if (count <= 1 || Fits(result))
                {
                    return result;
                }

                count--;
            }
        }, cancellationToken);
    }

    [McpServerTool(Name = "get_entity", Title = "Get entity",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Returns one queue, topic or subscription (with parent topic) resolved from current broker " +
        "metadata, including ownership, version, settings and, for subscriptions, rules. Read-only; never " +
        "returns message bodies, previews or application properties.")]
    public Task<CallToolResult> GetEntityAsync(
        [Description("Entity kind: Queue, Topic or Subscription.")] string kind,
        [Description("Exact entity name.")] string name,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var parsedKind = ValidateEntityTarget(kind, name, topic);
            var entity = await ResolveAsync(client, parsedKind.ToString(), name, topic, ct).ConfigureAwait(false);
            var target = new EntityTarget(entity.Kind, entity.Name, entity.Topic);
            IEntityManager manager = client;
            var snapshot = await manager.GetAsync(target, ct).ConfigureAwait(false);

            IReadOnlyList<RuleDefinition> rules = snapshot.Rules ?? [];
            if (entity.Kind == EntityKind.Subscription && snapshot.Rules is null)
            {
                IRuleManager ruleManager = client;
                var ruleSet = await ruleManager.GetAsync(target, ct).ConfigureAwait(false);
                if (!string.Equals(ruleSet.Version, snapshot.Version, StringComparison.Ordinal))
                {
                    throw new ManagementException(ManagementError.StaleTarget,
                        "The entity changed while reading rules.");
                }

                rules = ruleSet.Rules;
            }

            var count = Math.Min(100, rules.Count);
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                var result = new
                {
                    kind = snapshot.Target.Kind.ToString(),
                    name = snapshot.Target.Name,
                    topic = snapshot.Target.Topic,
                    instanceId = entity.InstanceId.ToString(),
                    configurationOwned = snapshot.ConfigurationOwned,
                    version = snapshot.Version,
                    settings = snapshot.Settings,
                    rulesTruncated = count < rules.Count,
                    ruleCount = rules.Count,
                    rules = rules.Take(count).ToArray()
                };
                if (Fits(result) || count == 0)
                {
                    return result;
                }

                count /= 2;
            }
        }, cancellationToken);
    }

    [McpServerTool(Name = "get_message_counts", Title = "Get message counts",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Returns current message counts for one queue, topic or subscription as active, locked, " +
        "deferred, scheduled, deadLetter and observedAt (UTC), plus attached AMQP receiver counts " +
        "(distinguishing session receivers), available credit where known, oldest active message age, " +
        "last settlement time, session requirement and entity status for queues and subscriptions. " +
        "Main delivery states are disjoint; deadLetter counts the separate dead-letter store. For a topic, " +
        "counts reflect only the topic's own routing or scheduled state, not totals across subscriptions; " +
        "each subscription reports its own routed copies. Read-only and non-consuming.")]
    public Task<CallToolResult> GetMessageCountsAsync(
        [Description("Entity kind: Queue, Topic or Subscription.")] string kind,
        [Description("Exact entity name.")] string name,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var parsedKind = ValidateEntityTarget(kind, name, topic);
            var entity = await ResolveAsync(client, parsedKind.ToString(), name, topic, ct).ConfigureAwait(false);
            var counts = await client.GetCountsAsync(entity, ct).ConfigureAwait(false);
            return new
            {
                active = counts.Active,
                locked = counts.Locked,
                deferred = counts.Deferred,
                scheduled = counts.Scheduled,
                deadLetter = counts.DeadLetter,
                observedAt = EntityUtc(counts.ObservedAt),
                attachedReceivers = counts.AttachedReceivers,
                sessionReceivers = counts.SessionReceivers,
                availableCredit = counts.AvailableCredit,
                oldestActiveEnqueuedAt = counts.OldestActiveEnqueuedAt is { } oldest ? EntityUtc(oldest) : null,
                oldestActiveAgeSeconds = OldestActiveAgeSeconds(counts.ObservedAt, counts.OldestActiveEnqueuedAt),
                lastSettledAt = counts.LastSettledAt is { } settled ? EntityUtc(settled) : null,
                requiresSession = counts.RequiresSession,
                status = counts.Status,
                isPaused = counts.Status is not null ? WaitingEntitiesOperations.IsPausedStatus(counts.Status) : (bool?)null
            };
        }, cancellationToken);
    }

    /// <summary>Resolves an entity name, including its parent topic, to a broker-scoped identity.</summary>
    private static async Task<EntityId> ResolveAsync(LocalManagementClient client, string kind, string name,
        string? topic, CancellationToken ct)
    {
        var parsedKind = ParseEntityKind(kind);
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException("name must be a non-empty entity name.", nameof(name));
        }

        if (name.Length > MaxEntityNameLength)
        {
            throw new ArgumentException("name is too long.", nameof(name));
        }

        ValidateEntityTopic(parsedKind, topic);
        if (parsedKind == EntityKind.Subscription)
        {
            var parent = await FindEntityAsync(client, EntityKind.Topic, topic!, null, ct).ConfigureAwait(false);
            return await FindEntityAsync(client, EntityKind.Subscription, name, parent, ct).ConfigureAwait(false);
        }

        return await FindEntityAsync(client, parsedKind, name, null, ct).ConfigureAwait(false);
    }

    private static async Task<EntityId> FindEntityAsync(LocalManagementClient client, EntityKind kind,
        string name, EntityId? parent, CancellationToken ct)
    {
        string? continuation = null;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var page = await client.ListEntitiesAsync(
                new EntityQuery(kind, parent, Search: name, Continuation: continuation, Limit: 100, ExactName: true),
                ct).ConfigureAwait(false);
            foreach (var item in page.Items)
            {
                if (item.Id.Kind == kind &&
                    item.Id.Name.Equals(name, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(item.Id.Topic, parent?.Name, StringComparison.OrdinalIgnoreCase))
                {
                    return item.Id;
                }
            }

            if (page.Continuation is null || string.Equals(page.Continuation, continuation, StringComparison.Ordinal))
            {
                break;
            }

            continuation = page.Continuation;
        }

        throw new ManagementException(ManagementError.NotFound, "The entity was not found.");
    }

    private static EntityKind ValidateEntityTarget(string? kind, string? name, string? topic)
    {
        var parsedKind = ParseEntityKind(kind);
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException("name must be a non-empty entity name.", nameof(name));
        }

        if (name.Length > MaxEntityNameLength)
        {
            throw new ArgumentException("name is too long.", nameof(name));
        }

        ValidateEntityTopic(parsedKind, topic);
        return parsedKind;
    }

    private static EntityKind ParseEntityKind(string? kind) => kind switch
    {
        var value when string.Equals(value, nameof(EntityKind.Queue), StringComparison.OrdinalIgnoreCase) =>
            EntityKind.Queue,
        var value when string.Equals(value, nameof(EntityKind.Topic), StringComparison.OrdinalIgnoreCase) =>
            EntityKind.Topic,
        var value when string.Equals(value, nameof(EntityKind.Subscription), StringComparison.OrdinalIgnoreCase) =>
            EntityKind.Subscription,
        _ => throw new ArgumentException("kind must be Queue, Topic or Subscription.", nameof(kind))
    };

    private static void ValidateEntityTopic(EntityKind kind, string? topic)
    {
        if (kind == EntityKind.Subscription)
        {
            if (string.IsNullOrWhiteSpace(topic))
            {
                throw new ArgumentException("topic is required for a Subscription.", nameof(topic));
            }

            if (topic.Length > MaxEntityNameLength)
            {
                throw new ArgumentException("topic is too long.", nameof(topic));
            }
        }
        else if (topic is not null)
        {
            throw new ArgumentException("topic is only valid for a Subscription.", nameof(topic));
        }
    }

    private static string? ValidateEntitySearch(string? search)
    {
        if (search is null)
        {
            return null;
        }

        if (search.Length > MaxEntitySearchLength)
        {
            throw new ArgumentException(
                $"search must be at most {MaxEntitySearchLength} characters.", nameof(search));
        }

        return search.Length == 0 ? null : search;
    }

    private static void ValidateEntityCursor(string? cursor)
    {
        if (cursor is not null && (string.IsNullOrWhiteSpace(cursor) || cursor.Length > MaxEntityCursorLength))
        {
            throw new ArgumentException("cursor is invalid or no longer available.", nameof(cursor));
        }
    }

    private static EntityPosition? EntityResumePosition(string? position, string? cursor)
    {
        if (position is null)
        {
            if (cursor is not null)
            {
                throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
            }

            return null;
        }

        EntityPosition? decoded;
        try
        {
            decoded = JsonSerializer.Deserialize<EntityPosition>(position, EntityPositionJsonOptions);
        }
        catch (JsonException)
        {
            throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
        }

        if (decoded is null || decoded.Skip < 0 || decoded.PageSize is < 1 or > 50 ||
            decoded.Continuation is { Length: > 1024 })
        {
            throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
        }

        return decoded;
    }

    private static string EntityPositionJson(EntityPosition position) =>
        JsonSerializer.Serialize(position, EntityPositionJsonOptions);

    private static object EntityItem(EntitySummary summary) => new
    {
        id = new
        {
            kind = summary.Id.Kind.ToString(),
            name = summary.Id.Name,
            topic = summary.Id.Topic,
            instanceId = summary.Id.InstanceId.ToString()
        },
        configurationOwned = summary.ConfigurationOwned,
        canEdit = summary.CanEdit,
        canSend = summary.CanSend,
        canReceive = summary.CanReceive,
        requiresSession = summary.RequiresSession,
        settings = summary.Settings
    };

    private static double? OldestActiveAgeSeconds(DateTimeOffset observedAt, DateTimeOffset? oldestActiveEnqueuedAt)
    {
        if (oldestActiveEnqueuedAt is not { } oldest)
        {
            return null;
        }

        var seconds = (observedAt - oldest).TotalSeconds;
        return Math.Round(Math.Max(0, seconds), 3, MidpointRounding.AwayFromZero);
    }

    private static string EntityUtc(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private sealed record EntityPosition(string? Continuation, int Skip, int PageSize);

    private sealed record PlacedEntity(EntitySummary Entity, string? Continuation, int Skip, int PageSize);
}
