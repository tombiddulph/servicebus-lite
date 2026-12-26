namespace ServiceBusLite.Management;

/// <summary>
/// Bounded read-only query for queues and subscriptions with active messages and no attached AMQP receivers.
/// </summary>
public sealed record WaitingEntitiesQuery(
    EntityKind? Kind = null,
    string? Topic = null,
    string? Search = null,
    bool IncludePaused = true,
    bool IncludeSessionEntities = true,
    int Limit = WaitingEntitiesOperations.DefaultLimit);

/// <summary>One queue or subscription with active messages and no attached AMQP receivers.</summary>
public sealed record WaitingEntityItem(
    EntityId Id,
    bool RequiresSession,
    string Status,
    bool IsPaused,
    int Active,
    int Locked,
    int Deferred,
    int Scheduled,
    int DeadLetter,
    int AttachedReceivers,
    int SessionReceivers,
    long? AvailableCredit,
    DateTimeOffset? OldestActiveEnqueuedAt,
    DateTimeOffset? LastSettledAt,
    DateTimeOffset ObservedAt);

/// <summary>Bounded read-only snapshot of entities with active messages and no attached AMQP receivers.</summary>
public sealed record WaitingEntitiesPage(
    IReadOnlyList<WaitingEntityItem> Items,
    DateTimeOffset ObservedAt,
    int ScannedEntities,
    int TotalWaiting,
    int ReceiverTelemetryUnavailable,
    bool Truncated);

public static class WaitingEntitiesOperations
{
    public const int DefaultLimit = 50;
    public const int MaxLimit = 50;
    public const int MaxScannedEntities = 500;
    public const int MaxTopicLength = 260;
    public const int MaxSearchLength = 512;

    public const string ObservationalNote =
        "Entities with active messages and no attached AMQP receivers. " +
        "A detached receiver can be normal for polling consumers; paused entities reject new receivers.";

    public static void Validate(WaitingEntitiesQuery? query)
    {
        if (query is null ||
            query.Limit is < 1 or > MaxLimit ||
            (query.Kind is { } kind && (!Enum.IsDefined(kind) || kind == EntityKind.Topic)) ||
            (query.Kind == EntityKind.Queue && query.Topic is not null) ||
            (query.Topic is not null && (string.IsNullOrWhiteSpace(query.Topic) || query.Topic.Length > MaxTopicLength)) ||
            query.Search is { Length: > MaxSearchLength })
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Invalid waiting entities query.");
        }
    }

    public static bool IsPausedStatus(string? status) =>
        string.Equals(status, "ReceiveDisabled", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(status, "Disabled", StringComparison.OrdinalIgnoreCase);

    public static async Task<WaitingEntitiesPage> ListWaitingEntitiesAsync(
        this IManagementReader reader,
        WaitingEntitiesQuery? query = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        query ??= new WaitingEntitiesQuery();
        Validate(query);

        var search = string.IsNullOrEmpty(query.Search) ? null : query.Search;
        var waiting = new List<WaitingEntityItem>();
        int scanned = 0;
        int unavailable = 0;
        bool truncated = false;
        DateTimeOffset? latestObserved = null;

        async Task<bool> InspectEntityAsync(EntitySummary entity)
        {
            if (scanned >= MaxScannedEntities)
            {
                truncated = true;
                return false;
            }

            cancellationToken.ThrowIfCancellationRequested();
            scanned++;
            MessageCounts counts;
            try
            {
                counts = await reader.GetCountsAsync(entity.Id, cancellationToken).ConfigureAwait(false);
            }
            catch (ManagementException ex) when (ex.Error is ManagementError.StaleTarget or ManagementError.NotFound)
            {
                return true;
            }

            if (latestObserved is null || counts.ObservedAt > latestObserved.Value)
            {
                latestObserved = counts.ObservedAt;
            }

            if (counts.AttachedReceivers is null)
            {
                unavailable++;
                return true;
            }

            if (counts.Active <= 0 || counts.AttachedReceivers.Value != 0)
            {
                return true;
            }

            var status = counts.Status ?? entity.Settings?.Status ?? (entity.CanReceive ? "Active" : "ReceiveDisabled");
            var isPaused = !entity.CanReceive || IsPausedStatus(status);
            var requiresSession = counts.RequiresSession ?? entity.RequiresSession;
            if ((!query.IncludePaused && isPaused) || (!query.IncludeSessionEntities && requiresSession))
            {
                return true;
            }

            waiting.Add(new WaitingEntityItem(
                entity.Id,
                requiresSession,
                status,
                isPaused,
                counts.Active,
                counts.Locked,
                counts.Deferred,
                counts.Scheduled,
                counts.DeadLetter,
                counts.AttachedReceivers.Value,
                counts.SessionReceivers ?? 0,
                counts.AvailableCredit,
                counts.OldestActiveEnqueuedAt,
                counts.LastSettledAt,
                counts.ObservedAt));
            return true;
        }

        if (query.Kind != EntityKind.Subscription && query.Topic is null)
        {
            string? continuation = null;
            while (!truncated)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var page = await reader.ListEntitiesAsync(
                    new EntityQuery(EntityKind.Queue, Search: search, Continuation: continuation, Limit: 100),
                    cancellationToken).ConfigureAwait(false);
                foreach (var entity in page.Items)
                {
                    if (!await InspectEntityAsync(entity).ConfigureAwait(false))
                    {
                        break;
                    }
                }

                if (truncated || page.Continuation is null ||
                    string.Equals(page.Continuation, continuation, StringComparison.Ordinal))
                {
                    break;
                }

                continuation = page.Continuation;
            }
        }

        if (!truncated && query.Kind != EntityKind.Queue)
        {
            if (query.Topic is { } topicName)
            {
                var topic = await FindTopicAsync(reader, topicName, cancellationToken).ConfigureAwait(false);
                await ScanTopicSubscriptionsAsync(topic.Id).ConfigureAwait(false);
            }
            else
            {
                string? topicContinuation = null;
                while (!truncated)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var topics = await reader.ListEntitiesAsync(
                        new EntityQuery(EntityKind.Topic, Continuation: topicContinuation, Limit: 100),
                        cancellationToken).ConfigureAwait(false);
                    foreach (var topic in topics.Items)
                    {
                        await ScanTopicSubscriptionsAsync(topic.Id).ConfigureAwait(false);
                        if (truncated)
                        {
                            break;
                        }
                    }

                    if (truncated || topics.Continuation is null ||
                        string.Equals(topics.Continuation, topicContinuation, StringComparison.Ordinal))
                    {
                        break;
                    }

                    topicContinuation = topics.Continuation;
                }
            }
        }

        var ordered = waiting
            .OrderBy(item => item.IsPaused)
            .ThenBy(item => item.OldestActiveEnqueuedAt ?? DateTimeOffset.MaxValue)
            .ThenByDescending(item => item.Active)
            .ThenBy(item => item.Id.Kind)
            .ThenBy(item => item.Id.Topic, StringComparer.OrdinalIgnoreCase)
            .ThenBy(item => item.Id.Name, StringComparer.OrdinalIgnoreCase)
            .ToArray();
        var items = ordered.Length > query.Limit ? ordered[..query.Limit] : ordered;
        truncated |= ordered.Length > items.Length;
        return new WaitingEntitiesPage(
            items,
            latestObserved ?? DateTimeOffset.UtcNow,
            scanned,
            ordered.Length,
            unavailable,
            truncated);

        async Task ScanTopicSubscriptionsAsync(EntityId topicId)
        {
            string? subContinuation = null;
            while (!truncated)
            {
                cancellationToken.ThrowIfCancellationRequested();
                EntityPage page;
                try
                {
                    page = await reader.ListEntitiesAsync(
                        new EntityQuery(EntityKind.Subscription, Parent: topicId, Search: search,
                            Continuation: subContinuation, Limit: 100),
                        cancellationToken).ConfigureAwait(false);
                }
                catch (ManagementException ex) when (ex.Error is ManagementError.StaleTarget or ManagementError.NotFound)
                {
                    return;
                }

                foreach (var subscription in page.Items)
                {
                    if (!await InspectEntityAsync(subscription).ConfigureAwait(false))
                    {
                        break;
                    }
                }

                if (truncated || page.Continuation is null ||
                    string.Equals(page.Continuation, subContinuation, StringComparison.Ordinal))
                {
                    break;
                }

                subContinuation = page.Continuation;
            }
        }
    }

    private static async Task<EntitySummary> FindTopicAsync(
        IManagementReader reader, string topicName, CancellationToken cancellationToken)
    {
        string? continuation = null;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var page = await reader.ListEntitiesAsync(
                new EntityQuery(EntityKind.Topic, Search: topicName, Continuation: continuation, Limit: 100, ExactName: true),
                cancellationToken).ConfigureAwait(false);
            foreach (var item in page.Items)
            {
                if (item.Id.Kind == EntityKind.Topic &&
                    item.Id.Name.Equals(topicName, StringComparison.OrdinalIgnoreCase))
                {
                    return item;
                }
            }

            if (page.Continuation is null || string.Equals(page.Continuation, continuation, StringComparison.Ordinal))
            {
                break;
            }

            continuation = page.Continuation;
        }

        throw new ManagementException(ManagementError.NotFound, "The topic was not found.");
    }
}
