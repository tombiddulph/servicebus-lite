using Microsoft.Data.Sqlite;
using RoutedTarget = (ServiceBusLite.Broker.MessageQueue Queue, ServiceBusLite.Broker.Message Message, System.DateTimeOffset? ScheduledFor);

namespace ServiceBusLite.Broker;

internal enum RedriveStatus { Committed, Conflict, NoMatch, Unsupported, Failed, Uncertain, Cancelled }

public sealed partial class MessageQueue
{
    internal (RedriveStatus Status, long[] Sequences) Redrive(long sequenceNumber,
        IReadOnlyList<RoutedTarget> batch,
        RemovalPreview.Candidate? reviewed = null)
    {
        // Moves only commit atomically into queues backed by this queue's store.
        if (batch.Any(item => item.Queue._store != _store ||
            item.ScheduledFor.HasValue || item.Queue.IsDeadLetterQueue))
        {
            return (RedriveStatus.Unsupported, []);
        }

        // A topic publication marker records diagnostics but creates no delivery.
        if (batch.All(item => item.Message.PublishTopic is not null))
        {
            return (RedriveStatus.NoMatch, []);
        }

        var (scope, expanded) = LockAndExpand(batch, [this]);
        using (scope)
        {
            lock (_sync)
            {
                if (_disposed || _parent?._disposed == true || !_messages.TryGetValue(sequenceNumber, out var entry) ||
                    entry.State != MessageState.Active || entry.ExpiresAt <= _time.GetUtcNow() ||
                    reviewed is { } item && (item.Sequence != sequenceNumber || item.DeliveryCount != entry.DeliveryCount ||
                        !item.Identity.TryGetTarget(out var original) || original != entry.Message))
                {
                    return (RedriveStatus.Conflict, []);
                }

                return (RedriveStatus.Committed, EnqueueBatchLocked(batch, expanded, this, entry));
            }
        }
    }

    internal (RedriveStatus Status, long[] Sequences)[] RedriveBatch(
        IReadOnlyList<(RemovalPreview.Candidate Candidate, IReadOnlyList<RoutedTarget> Batch)> items)
    {
        var results = new (RedriveStatus Status, long[] Sequences)[items.Count];
        if (items.Count == 0)
        {
            return results;
        }

        if (_store is null || items.Count == 1)
        {
            for (var i = 0; i < items.Count; i++)
            {
                results[i] = Redrive(items[i].Candidate.Sequence, items[i].Batch, items[i].Candidate);
            }

            return results;
        }

        var eligibleIndices = new List<int>(items.Count);
        var eligibleBatches = new List<IReadOnlyList<RoutedTarget>>(items.Count);
        for (var i = 0; i < items.Count; i++)
        {
            var batch = items[i].Batch;
            if (batch.Any(item => item.Queue._store != _store ||
                item.ScheduledFor.HasValue || item.Queue.IsDeadLetterQueue))
            {
                results[i] = (RedriveStatus.Unsupported, []);
            }
            else if (batch.All(item => item.Message.PublishTopic is not null))
            {
                results[i] = (RedriveStatus.NoMatch, []);
            }
            else
            {
                eligibleIndices.Add(i);
                eligibleBatches.Add(batch);
            }
        }

        if (eligibleIndices.Count == 0)
        {
            return results;
        }

        var (scope, expandedBatches) = LockAndExpandMany(eligibleBatches, [this]);
        using (scope)
        {
            lock (_sync)
            {
                var committed = new List<(int Index, Entry Entry, IReadOnlyList<RoutedTarget> Batch, List<RoutedTarget> Expanded, RoutedPlan Plan, RoutedCommitResult Commit)>(eligibleIndices.Count);
                var seenSources = new HashSet<long>();
                var stopIndex = eligibleIndices.Count;

                _store.RunInTransaction(() =>
                {
                    for (var k = 0; k < eligibleIndices.Count; k++)
                    {
                        var i = eligibleIndices[k];
                        var candidate = items[i].Candidate;
                        var batch = items[i].Batch;
                        var expanded = expandedBatches[k];
                        if (_disposed || _parent?._disposed == true ||
                            !_messages.TryGetValue(candidate.Sequence, out var entry) ||
                            entry.State != MessageState.Active || entry.ExpiresAt <= _time.GetUtcNow() ||
                            !seenSources.Add(candidate.Sequence) ||
                            candidate.DeliveryCount != entry.DeliveryCount ||
                            !candidate.Identity.TryGetTarget(out var original) || original != entry.Message)
                        {
                            results[i] = (RedriveStatus.Conflict, []);
                            continue;
                        }

                        var collision = false;
                        try
                        {
                            _store.RunInTransaction(() =>
                            {
                                TryPrepareRoutedPlan(this, expanded, checkDuplicates: false, isMove: false,
                                    deadLetter: false, reason: null, description: null, out var plan);
                                var commit = CommitRoutedPlan(this, plan, this, entry, batch,
                                    keepConsumedWhenNoMessages: false);
                                committed.Add((i, entry, batch, expanded, plan, commit));
                                collision = HasSequenceCollision(plan, commit);
                            });
                        }
                        catch (SqliteException ex) when (ex.SqliteErrorCode is 5 or 6 or 19)
                        {
                            results[i] = (RedriveStatus.Failed, []);
                            continue;
                        }
                        catch (ObjectDisposedException)
                        {
                            results[i] = (RedriveStatus.Conflict, []);
                            continue;
                        }

                        if (collision)
                        {
                            stopIndex = k + 1;
                            break;
                        }
                    }
                });

                var uncertain = false;
                foreach (var item in committed)
                {
                    if (uncertain)
                    {
                        results[item.Index] = (RedriveStatus.Cancelled, []);
                        continue;
                    }

                    try
                    {
                        var sequences = ApplyEnqueueBatchInMemory(
                            this, item.Batch, item.Expanded, item.Plan, item.Commit, item.Entry);
                        results[item.Index] = (RedriveStatus.Committed, sequences);
                    }
                    catch (ObjectDisposedException)
                    {
                        results[item.Index] = (RedriveStatus.Conflict, []);
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        results[item.Index] = (RedriveStatus.Uncertain, []);
                        uncertain = true;
                    }
                }

                for (var k = stopIndex; k < eligibleIndices.Count; k++)
                {
                    results[eligibleIndices[k]] = (RedriveStatus.Cancelled, []);
                }
            }
        }

        return results;
    }
}
