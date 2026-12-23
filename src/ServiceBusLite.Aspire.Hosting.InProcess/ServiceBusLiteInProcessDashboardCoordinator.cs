using System.Collections.Immutable;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Aspire.Hosting.InProcess;

internal sealed partial class ServiceBusLiteInProcessDashboardCoordinator : IAsyncDisposable
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(250);

    private readonly ServiceBusLiteInProcessResource _broker;
    private readonly IReadOnlyList<ServiceBusLiteInProcessQueueResource> _queues;
    private readonly IReadOnlyList<ServiceBusLiteInProcessTopicResource> _topics;
    private readonly IReadOnlyList<ServiceBusLiteInProcessSubscriptionResource> _subscriptions;
    private readonly ResourceNotificationService _notifications;
    private readonly ResourceLoggerService _loggers;
    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _refreshSignal = new(0, 1);
    private readonly Dictionary<IResource, EntitySnapshotState> _lastStates = [];
    private long _lastActivityPosition;
    private Guid _lastActivityBrokerId;
    private Task? _loopTask;
    private int _disposed;

    private sealed record EntitySnapshotState(int Active, int DeadLetter, int Scheduled, string Status);

    public ServiceBusLiteInProcessDashboardCoordinator(
        ServiceBusLiteInProcessResource broker,
        IEnumerable<IResource> modelResources,
        ResourceNotificationService notifications,
        ResourceLoggerService loggers)
    {
        _broker = broker;
        _queues = [.. modelResources.OfType<ServiceBusLiteInProcessQueueResource>().Where(q => q.Broker == broker)];
        _topics = [.. modelResources.OfType<ServiceBusLiteInProcessTopicResource>().Where(t => t.Broker == broker)];
        _subscriptions = [.. modelResources.OfType<ServiceBusLiteInProcessSubscriptionResource>().Where(s => s.Broker == broker)];
        _notifications = notifications;
        _loggers = loggers;
        _broker.StateChanged += TriggerRefresh;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await PublishInitialSnapshotsAsync(cancellationToken).ConfigureAwait(false);
        await RefreshOnceAsync(cancellationToken).ConfigureAwait(false);
        _loopTask = RunLoopAsync(_stop.Token);
    }

    public void TriggerRefresh()
    {
        if (Volatile.Read(ref _disposed) == 0)
        {
            try
            {
                _refreshSignal.Release();
            }
            catch (SemaphoreFullException)
            {
            }
        }
    }

    public static async Task<ExecuteCommandResult> ExecutePurgeAsync(
        ServiceBusLiteInProcessResource broker,
        EntityKind kind,
        string entityName,
        string? topicName,
        Subqueue subqueue,
        CancellationToken cancellationToken)
    {
        var runtime = broker.Runtime;
        if (runtime is null || !runtime.IsReady)
        {
            return CommandResults.Failure("Broker is not ready.");
        }

        try
        {
            var entityId = await ResolveEntityIdAsync(runtime.Reader, kind, entityName, topicName, cancellationToken)
                .ConfigureAwait(false);
            if (entityId is null)
            {
                return CommandResults.Failure($"Entity '{entityName}' was not found.");
            }

            var session = runtime.Removal.CreateRemovalSession();
            var removedCount = 0;
            long fromSequence = 0;
            var filterState = subqueue == Subqueue.Main ? DeliveryState.Active : (DeliveryState?)null;
            while (true)
            {
                var page = await runtime.Reader.ListMessagesAsync(
                    new MessageQuery(entityId, subqueue, filterState, fromSequence, 100),
                    cancellationToken).ConfigureAwait(false);
                if (page.Items.Count == 0)
                {
                    break;
                }

                var sequences = page.Items.Select(m => m.Key.SequenceNumber).ToArray();
                var review = session.Preview(new RemovalSelection(entityId, subqueue, sequences), cancellationToken);
                if (review.Eligible.Count > 0)
                {
                    var outcome = session.Remove(
                        new ConfirmRemoval(review.ReviewId, entityId, subqueue, entityId.Name),
                        cancellationToken);
                    removedCount += outcome.Removed.Count;
                }

                if (page.NextSequence is not { } next)
                {
                    break;
                }

                fromSequence = next;
            }

            broker.NotifyStateChanged();
            return CommandResults.Success($"Purged {removedCount} message(s) from {entityName} ({subqueue}).");
        }
        catch (ManagementException ex)
        {
            return CommandResults.Failure(ex.Message);
        }
    }

    public static async Task<ExecuteCommandResult> ExecuteRedriveDeadLettersAsync(
        ServiceBusLiteInProcessResource broker,
        EntityKind kind,
        string entityName,
        string? topicName,
        CancellationToken cancellationToken)
    {
        var runtime = broker.Runtime;
        if (runtime is null || !runtime.IsReady)
        {
            return CommandResults.Failure("Broker is not ready.");
        }

        try
        {
            var entityId = await ResolveEntityIdAsync(runtime.Reader, kind, entityName, topicName, cancellationToken)
                .ConfigureAwait(false);
            if (entityId is null)
            {
                return CommandResults.Failure($"Entity '{entityName}' was not found.");
            }

            var session = runtime.Removal.CreateRemovalSession();
            var redrivenCount = 0;
            long fromSequence = 0;
            while (true)
            {
                var page = await runtime.Reader.ListMessagesAsync(
                    new MessageQuery(entityId, Subqueue.DeadLetter, null, fromSequence, 100),
                    cancellationToken).ConfigureAwait(false);
                if (page.Items.Count == 0)
                {
                    break;
                }

                var sequences = page.Items.Select(m => m.Key.SequenceNumber).ToArray();
                var review = session.PreviewRedrive(
                    new RemovalSelection(entityId, Subqueue.DeadLetter, sequences),
                    cancellationToken);
                var results = session.Redrive(
                    new ConfirmRemoval(review.ReviewId, entityId, Subqueue.DeadLetter, entityId.Name),
                    cancellationToken);
                redrivenCount += results.Count(r => r.Outcome == RedriveOutcome.Committed);

                if (page.NextSequence is not { } next)
                {
                    break;
                }

                fromSequence = next;
            }

            broker.NotifyStateChanged();
            return CommandResults.Success($"Redriven {redrivenCount} dead-letter message(s) for {entityName}.");
        }
        catch (ManagementException ex)
        {
            return CommandResults.Failure(ex.Message);
        }
    }

    public static async Task<ExecuteCommandResult> ExecuteSetReceiveStatusAsync(
        ServiceBusLiteInProcessResource broker,
        EntityKind kind,
        string entityName,
        string? topicName,
        MessagingStatus status,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var runtime = broker.Runtime;
        if (runtime is null || !runtime.IsReady)
        {
            return CommandResults.Failure("Broker is not ready.");
        }

        try
        {
            runtime.SetEntityReceiveStatus(kind, entityName, topicName, status);
            broker.NotifyStateChanged();
            await Task.Yield();
            return CommandResults.Success($"{entityName} status updated to {status}.");
        }
        catch (Exception ex) when (ex is InvalidOperationException or ManagementException)
        {
            return CommandResults.Failure(ex.Message);
        }
    }

    private async Task PublishInitialSnapshotsAsync(CancellationToken cancellationToken)
    {
        var runtime = _broker.Runtime;
        if (runtime is null)
        {
            return;
        }

        var brokerUrls = BuildBrokerUrls(runtime);
        await _notifications.PublishUpdateAsync(_broker, snapshot => snapshot with
        {
            State = new ResourceStateSnapshot(KnownResourceStates.Running, KnownResourceStateStyles.Success),
            StartTimeStamp = snapshot.StartTimeStamp ?? DateTime.UtcNow,
            Urls = brokerUrls
        }).ConfigureAwait(false);

        foreach (var topic in _topics)
        {
            var topicUrls = BuildEntityUrls(runtime, topic, $"topic={Uri.EscapeDataString(topic.EntityName)}");
            await _notifications.PublishUpdateAsync(topic, snapshot => snapshot with
            {
                State = new ResourceStateSnapshot(KnownResourceStates.Running, KnownResourceStateStyles.Success),
                StartTimeStamp = snapshot.StartTimeStamp ?? DateTime.UtcNow,
                Urls = topicUrls
            }).ConfigureAwait(false);
        }

        foreach (var queue in _queues)
        {
            var queueUrls = BuildEntityUrls(runtime, queue, $"queue={Uri.EscapeDataString(queue.EntityName)}");
            await _notifications.PublishUpdateAsync(queue, snapshot => snapshot with
            {
                State = new ResourceStateSnapshot(KnownResourceStates.Running, KnownResourceStateStyles.Success),
                StartTimeStamp = snapshot.StartTimeStamp ?? DateTime.UtcNow,
                Urls = queueUrls
            }).ConfigureAwait(false);
        }

        foreach (var sub in _subscriptions)
        {
            var subUrls = BuildEntityUrls(
                runtime,
                sub,
                $"topic={Uri.EscapeDataString(sub.Parent.EntityName)}&subscription={Uri.EscapeDataString(sub.EntityName)}");
            await _notifications.PublishUpdateAsync(sub, snapshot => snapshot with
            {
                State = new ResourceStateSnapshot(KnownResourceStates.Running, KnownResourceStateStyles.Success),
                StartTimeStamp = snapshot.StartTimeStamp ?? DateTime.UtcNow,
                Urls = subUrls
            }).ConfigureAwait(false);
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    private static ImmutableArray<UrlSnapshot> BuildBrokerUrls(InProcessBrokerRuntime runtime)
    {
        var builder = ImmutableArray.CreateBuilder<UrlSnapshot>();
        builder.Add(new UrlSnapshot("Health", $"http://127.0.0.1:{runtime.HttpPort}/health", false)
        {
            DisplayProperties = new UrlDisplayPropertiesSnapshot("Health", 10)
        });
        if (runtime.ExplorerEndpoint is { } explorer)
        {
            builder.Add(new UrlSnapshot("Explorer", $"{explorer.GetLeftPart(UriPartial.Authority)}/$explorer/", false)
            {
                DisplayProperties = new UrlDisplayPropertiesSnapshot("Explorer", 20)
            });
        }

        return builder.ToImmutable();
    }

    private static ImmutableArray<UrlSnapshot> BuildEntityUrls(
        InProcessBrokerRuntime runtime,
        IResource resource,
        string query)
    {
        if (runtime.ExplorerEndpoint is not { } explorer ||
            !resource.Annotations.OfType<ExplorerLinkRequestedAnnotation>().Any())
        {
            return [];
        }

        var url = $"{explorer.GetLeftPart(UriPartial.Authority)}/$explorer/entities?{query}";
        return
        [
            new UrlSnapshot("Explorer", url, false)
            {
                DisplayProperties = new UrlDisplayPropertiesSnapshot("Explorer", 10)
            }
        ];
    }

    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await _refreshSignal.WaitAsync(PollInterval, cancellationToken).ConfigureAwait(false);
                await RefreshOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Keep monitoring resilient if an entity is temporarily mid-transition.
            }
        }
    }

    private async Task RefreshOnceAsync(CancellationToken cancellationToken)
    {
        var runtime = _broker.Runtime;
        if (runtime is null || !runtime.IsReady)
        {
            return;
        }

        await RefreshQueuesAsync(runtime, cancellationToken).ConfigureAwait(false);
        await RefreshSubscriptionsAsync(runtime, cancellationToken).ConfigureAwait(false);
        StreamActivityLogs(runtime);
    }

    private async Task RefreshQueuesAsync(InProcessBrokerRuntime runtime, CancellationToken cancellationToken)
    {
        if (_queues.Count == 0)
        {
            return;
        }

        var page = await runtime.Reader.ListEntitiesAsync(new EntityQuery(EntityKind.Queue, Limit: 100), cancellationToken)
            .ConfigureAwait(false);
        var byName = page.Items.ToDictionary(item => item.Id.Name, StringComparer.OrdinalIgnoreCase);

        foreach (var queue in _queues)
        {
            if (!byName.TryGetValue(queue.EntityName, out var summary))
            {
                continue;
            }

            var counts = await runtime.Reader.GetCountsAsync(summary.Id, cancellationToken).ConfigureAwait(false);
            var status = summary.Settings?.Status ?? nameof(MessagingStatus.Active);
            await PublishEntitySnapshotIfChangedAsync(queue, counts, status).ConfigureAwait(false);
        }
    }

    private async Task RefreshSubscriptionsAsync(InProcessBrokerRuntime runtime, CancellationToken cancellationToken)
    {
        if (_subscriptions.Count == 0)
        {
            return;
        }

        var topicsPage = await runtime.Reader.ListEntitiesAsync(new EntityQuery(EntityKind.Topic, Limit: 100), cancellationToken)
            .ConfigureAwait(false);
        var topicsByName = topicsPage.Items.ToDictionary(item => item.Id.Name, StringComparer.OrdinalIgnoreCase);

        foreach (var topicGroup in _subscriptions.GroupBy(s => s.Parent.EntityName, StringComparer.OrdinalIgnoreCase))
        {
            if (!topicsByName.TryGetValue(topicGroup.Key, out var topicSummary))
            {
                continue;
            }

            var subsPage = await runtime.Reader.ListEntitiesAsync(
                new EntityQuery(EntityKind.Subscription, Parent: topicSummary.Id, Limit: 100),
                cancellationToken).ConfigureAwait(false);
            var subsByName = subsPage.Items.ToDictionary(item => item.Id.Name, StringComparer.OrdinalIgnoreCase);

            foreach (var sub in topicGroup)
            {
                if (!subsByName.TryGetValue(sub.EntityName, out var summary))
                {
                    continue;
                }

                var counts = await runtime.Reader.GetCountsAsync(summary.Id, cancellationToken).ConfigureAwait(false);
                var status = summary.Settings?.Status ?? nameof(MessagingStatus.Active);
                await PublishEntitySnapshotIfChangedAsync(sub, counts, status).ConfigureAwait(false);
            }
        }
    }

    private async Task PublishEntitySnapshotIfChangedAsync(
        IResource resource,
        MessageCounts counts,
        string status)
    {
        var next = new EntitySnapshotState(counts.Active, counts.DeadLetter, counts.Scheduled, status);
        if (_lastStates.TryGetValue(resource, out var previous) && previous == next)
        {
            return;
        }

        _lastStates[resource] = next;
        var stateSnapshot = string.Equals(status, nameof(MessagingStatus.Active), StringComparison.OrdinalIgnoreCase)
            ? new ResourceStateSnapshot(KnownResourceStates.Running, KnownResourceStateStyles.Success)
            : new ResourceStateSnapshot("Suspended", KnownResourceStateStyles.Warn);

        await _notifications.PublishUpdateAsync(resource, snapshot =>
        {
            var props = snapshot.Properties
                .Where(p => p.Name is not ("ActiveMessages" or "DeadLetterMessages" or "ScheduledMessages" or "Status"))
                .ToList();
            props.Add(new ResourcePropertySnapshot("ActiveMessages", counts.Active) { IsHighlighted = true, SortOrder = 1 });
            props.Add(new ResourcePropertySnapshot("DeadLetterMessages", counts.DeadLetter) { IsHighlighted = true, SortOrder = 2 });
            props.Add(new ResourcePropertySnapshot("ScheduledMessages", counts.Scheduled) { SortOrder = 3 });
            props.Add(new ResourcePropertySnapshot("Status", status) { SortOrder = 4 });

            return snapshot with
            {
                State = stateSnapshot,
                Properties = [.. props]
            };
        }).ConfigureAwait(false);
    }

    private void StreamActivityLogs(InProcessBrokerRuntime runtime)
    {
        var status = runtime.ActivityReader.GetActivityStatus();
        if (status.BrokerInstanceId != _lastActivityBrokerId)
        {
            _lastActivityBrokerId = status.BrokerInstanceId;
            _lastActivityPosition = 0;
        }

        if (status.Latest <= _lastActivityPosition)
        {
            return;
        }

        var collected = new List<ActivityEvent>();
        long? through = status.Latest;
        while (through is { } cursor && cursor > _lastActivityPosition && cursor > status.MissingThrough)
        {
            var page = runtime.ActivityReader.ReadActivity(new ActivityQuery(status.BrokerInstanceId, cursor));
            if (page.Events.Count == 0)
            {
                break;
            }

            foreach (var ev in page.Events)
            {
                if (ev.Position <= _lastActivityPosition)
                {
                    through = null;
                    break;
                }

                collected.Add(ev);
            }

            if (through is null)
            {
                break;
            }

            through = page.NextThrough;
        }

        _lastActivityPosition = status.Latest;
        if (collected.Count == 0)
        {
            return;
        }

        collected.Reverse();
        var brokerLogger = _loggers.GetLogger(_broker);
        foreach (var ev in collected)
        {
            var target = ResolveLoggerTarget(ev.EntityPath);
            var message = FormatActivityEvent(ev);
            LogActivityEvent(brokerLogger, message);
            if (target is not null)
            {
                var targetLogger = _loggers.GetLogger(target);
                LogActivityEvent(targetLogger, message);
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "{Event}")]
    private static partial void LogActivityEvent(ILogger logger, string @event);

    private IResource? ResolveLoggerTarget(string? entityPath)
    {
        if (string.IsNullOrWhiteSpace(entityPath))
        {
            return null;
        }

        const string dlqSuffix = "/$deadletterqueue";
        var normalized = entityPath.EndsWith(dlqSuffix, StringComparison.OrdinalIgnoreCase)
            ? entityPath[..^dlqSuffix.Length]
            : entityPath;

        foreach (var queue in _queues)
        {
            if (string.Equals(queue.EntityPath, normalized, StringComparison.OrdinalIgnoreCase))
            {
                return queue;
            }
        }

        foreach (var sub in _subscriptions)
        {
            if (string.Equals(sub.EntityPath, normalized, StringComparison.OrdinalIgnoreCase))
            {
                return sub;
            }
        }

        foreach (var topic in _topics)
        {
            if (string.Equals(topic.EntityPath, normalized, StringComparison.OrdinalIgnoreCase))
            {
                return topic;
            }
        }

        return null;
    }

    private static string FormatActivityEvent(ActivityEvent ev)
    {
        var path = ev.EntityPath ?? "<broker>";
        var seq = ev.SequenceNumber is { } s ? $" seq={s}" : "";
        var msgId = ev.MessageId is not null ? $" msgId={ev.MessageId}" : "";
        var rule = ev.RuleName is not null ? $" rule={ev.RuleName}" : "";
        return $"[{ev.TimestampUtc:HH:mm:ss.fff}] {ev.Result} {path}{seq}{msgId}{rule}";
    }

    private static async Task<EntityId?> ResolveEntityIdAsync(
        IManagementReader reader,
        EntityKind kind,
        string entityName,
        string? topicName,
        CancellationToken cancellationToken)
    {
        if (kind == EntityKind.Queue)
        {
            var page = await reader.ListEntitiesAsync(
                new EntityQuery(EntityKind.Queue, Search: entityName, ExactName: true, Limit: 10),
                cancellationToken).ConfigureAwait(false);
            return page.Items.FirstOrDefault(e => string.Equals(e.Id.Name, entityName, StringComparison.OrdinalIgnoreCase))?.Id;
        }

        if (kind == EntityKind.Subscription && topicName is not null)
        {
            var topics = await reader.ListEntitiesAsync(
                new EntityQuery(EntityKind.Topic, Search: topicName, ExactName: true, Limit: 10),
                cancellationToken).ConfigureAwait(false);
            var topicId = topics.Items.FirstOrDefault(t => string.Equals(t.Id.Name, topicName, StringComparison.OrdinalIgnoreCase))?.Id;
            if (topicId is null)
            {
                return null;
            }

            var subs = await reader.ListEntitiesAsync(
                new EntityQuery(EntityKind.Subscription, Parent: topicId, Search: entityName, ExactName: true, Limit: 10),
                cancellationToken).ConfigureAwait(false);
            return subs.Items.FirstOrDefault(s => string.Equals(s.Id.Name, entityName, StringComparison.OrdinalIgnoreCase))?.Id;
        }

        return null;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _broker.StateChanged -= TriggerRefresh;
        _stop.Cancel();
        if (_loopTask is not null)
        {
            try
            {
                await _loopTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
            }
        }

        _refreshSignal.Dispose();
        _stop.Dispose();
    }
}

internal sealed class ExplorerLinkRequestedAnnotation : IResourceAnnotation;
