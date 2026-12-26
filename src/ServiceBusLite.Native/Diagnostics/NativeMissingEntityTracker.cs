using ServiceBusLite.Management;

namespace ServiceBusLite.Native.Diagnostics;

/// <summary>
/// Local, bounded tracker of entity-not-found failures across administration requests
/// and AMQP link attachments. Targets are sanitized before retention so query strings,
/// fragments, headers, control characters and credentials are never stored.
/// </summary>
internal sealed class NativeMissingEntityTracker
{
    private const string ManagementSuffix = "/$management";
    private const string DeadLetterSuffix = "/$deadletterqueue";
    private const string TransferDeadLetterSuffix = "/$transfer/$deadletterqueue";

    private readonly Lock _gate = new();
    private readonly TimeProvider _timeProvider;
    private readonly int _capacity;
    private readonly Dictionary<EntryKey, LinkedListNode<TrackedEntry>> _entries = [with(EntryKeyComparer.Instance)];
    private readonly LinkedList<TrackedEntry> _order = new();
    private bool _isTruncated;

    internal NativeMissingEntityTracker(
        TimeProvider? timeProvider = null,
        int capacity = NativeDiagnosticsLimits.MaxMissingEntities)
    {
        if (capacity < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Capacity must be positive.");
        }

        _timeProvider = timeProvider ?? TimeProvider.System;
        _capacity = capacity;
    }

    internal void Record(MissingEntityOperation operation, MissingEntityType entityType, string? rawTarget)
    {
        string? target = SanitizeTarget(rawTarget);
        if (target is null)
        {
            return;
        }

        MissingEntityType effectiveType = IsSubscriptionPath(target)
            ? MissingEntityType.Subscription
            : entityType;
        var key = new EntryKey(operation, effectiveType, target);
        DateTimeOffset now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            if (_entries.TryGetValue(key, out LinkedListNode<TrackedEntry>? existingNode))
            {
                TrackedEntry existing = existingNode.Value;
                existing.Count++;
                existing.LastSeenUtc = now;
                if (existing.Resolved)
                {
                    existing.Resolved = false;
                    existing.ResolvedAtUtc = null;
                }

                _order.Remove(existingNode);
                _order.AddFirst(existingNode);
                return;
            }

            if (_entries.Count >= _capacity)
            {
                EvictLocked();
                _isTruncated = true;
            }

            var entry = new TrackedEntry(key, target, now);
            LinkedListNode<TrackedEntry> node = _order.AddFirst(entry);
            _entries.Add(key, node);
        }
    }

    internal void MarkResolved(string? entityName, MissingEntityType entityType)
    {
        string? target = SanitizeTarget(entityName);
        if (target is null)
        {
            return;
        }

        MissingEntityType effectiveType = IsSubscriptionPath(target)
            ? MissingEntityType.Subscription
            : entityType;
        DateTimeOffset now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            foreach (TrackedEntry entry in _order)
            {
                if (entry.Resolved)
                {
                    continue;
                }

                if (!string.Equals(entry.Target, target, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (!IsCompatible(entry.Key.EntityType, effectiveType))
                {
                    continue;
                }

                entry.Resolved = true;
                entry.ResolvedAtUtc = now;
            }
        }
    }

    internal MissingEntitiesSnapshot GetSnapshot()
    {
        lock (_gate)
        {
            var items = new List<MissingEntityReport>(_order.Count);
            foreach (TrackedEntry entry in _order)
            {
                items.Add(new MissingEntityReport(
                    entry.Key.Operation,
                    entry.Key.EntityType,
                    entry.Target,
                    entry.FirstSeenUtc,
                    entry.LastSeenUtc,
                    entry.Count,
                    entry.Resolved,
                    entry.ResolvedAtUtc));
            }

            items.Sort(static (left, right) =>
            {
                int resolved = left.Resolved.CompareTo(right.Resolved);
                if (resolved != 0)
                {
                    return resolved;
                }

                int seen = right.LastSeenUtc.CompareTo(left.LastSeenUtc);
                if (seen != 0)
                {
                    return seen;
                }

                int target = StringComparer.OrdinalIgnoreCase.Compare(left.Target, right.Target);
                if (target != 0)
                {
                    return target;
                }

                return left.Operation.CompareTo(right.Operation);
            });

            return new MissingEntitiesSnapshot(items, _isTruncated, _capacity);
        }
    }

    internal static MissingEntityType InferEntityType(string? rawTarget, bool preferQueueForSingleSegment)
    {
        string? sanitized = SanitizeTarget(rawTarget);
        if (sanitized is null)
        {
            return MissingEntityType.Unknown;
        }

        if (IsSubscriptionPath(sanitized))
        {
            return MissingEntityType.Subscription;
        }

        if (!sanitized.Contains('/', StringComparison.Ordinal) && preferQueueForSingleSegment)
        {
            return MissingEntityType.Queue;
        }

        return MissingEntityType.Unknown;
    }

    internal static string? SanitizeTarget(string? rawTarget)
    {
        if (string.IsNullOrWhiteSpace(rawTarget))
        {
            return null;
        }

        string value = TruncateAtDelimiterOrControl(rawTarget.Trim());
        if (value.Length == 0)
        {
            return null;
        }

        int schemeSeparator = value.IndexOf("://", StringComparison.Ordinal);
        if (schemeSeparator >= 0)
        {
            if (Uri.TryCreate(value, UriKind.Absolute, out Uri? uri))
            {
                value = uri.AbsolutePath;
            }
            else
            {
                int pathStart = value.IndexOf('/', schemeSeparator + 3);
                if (pathStart < 0)
                {
                    return null;
                }

                value = value[pathStart..];
            }
        }

        try
        {
            value = Uri.UnescapeDataString(value);
        }
        catch (UriFormatException)
        {
            return null;
        }

        value = TruncateAtDelimiterOrControl(value.Trim()).Trim('/');
        if (value.Length == 0)
        {
            return null;
        }

        if (value.EndsWith(ManagementSuffix, StringComparison.OrdinalIgnoreCase))
        {
            value = value[..^ManagementSuffix.Length].TrimEnd('/');
        }

        if (value.EndsWith(TransferDeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            value = value[..^TransferDeadLetterSuffix.Length].TrimEnd('/');
        }
        else if (value.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            value = value[..^DeadLetterSuffix.Length].TrimEnd('/');
        }

        if (value.Length == 0 ||
            value.StartsWith('$') ||
            value.Equals("health", StringComparison.OrdinalIgnoreCase) ||
            value.Equals("metrics", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        string[] segments = value.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length == 0)
        {
            return null;
        }

        for (int i = 0; i < segments.Length; i++)
        {
            string segment = segments[i];
            if (segment is "." or ".." || segment.StartsWith('$') || !IsSafeSegment(segment))
            {
                return null;
            }
        }

        if (segments.Length == 3 && segments[1].Equals("Subscriptions", StringComparison.OrdinalIgnoreCase))
        {
            segments[1] = "Subscriptions";
        }

        string normalized = string.Join('/', segments);
        if (normalized.Length > NativeDiagnosticsLimits.MaxMissingEntityTargetLength)
        {
            normalized = normalized[..NativeDiagnosticsLimits.MaxMissingEntityTargetLength].TrimEnd('/');
        }

        return normalized.Length > 0 ? normalized : null;
    }

    private void EvictLocked()
    {
        LinkedListNode<TrackedEntry>? candidate = null;
        for (LinkedListNode<TrackedEntry>? node = _order.Last; node is not null; node = node.Previous)
        {
            if (node.Value.Resolved)
            {
                candidate = node;
                break;
            }
        }

        candidate ??= _order.Last;
        if (candidate is not null)
        {
            _order.Remove(candidate);
            _entries.Remove(candidate.Value.Key);
        }
    }

    private static bool IsCompatible(MissingEntityType recorded, MissingEntityType appeared) =>
        recorded == MissingEntityType.Unknown ||
        appeared == MissingEntityType.Unknown ||
        recorded == appeared;

    private static bool IsSubscriptionPath(string sanitized)
    {
        string[] parts = sanitized.Split('/');
        return parts.Length == 3 && parts[1].Equals("Subscriptions", StringComparison.OrdinalIgnoreCase);
    }

    private static string TruncateAtDelimiterOrControl(string value)
    {
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (c is '?' or '#' || char.IsControl(c))
            {
                return value[..i];
            }
        }

        return value;
    }

    private static bool IsSafeSegment(string segment)
    {
        foreach (char c in segment)
        {
            if (!(char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' or '~'))
            {
                return false;
            }
        }

        return true;
    }

    private readonly record struct EntryKey(
        MissingEntityOperation Operation,
        MissingEntityType EntityType,
        string Target);

    private sealed class EntryKeyComparer : IEqualityComparer<EntryKey>
    {
        internal static readonly EntryKeyComparer Instance = new();

        public bool Equals(EntryKey x, EntryKey y) =>
            x.Operation == y.Operation &&
            x.EntityType == y.EntityType &&
            StringComparer.OrdinalIgnoreCase.Equals(x.Target, y.Target);

        public int GetHashCode(EntryKey obj) =>
            HashCode.Combine(obj.Operation, obj.EntityType, StringComparer.OrdinalIgnoreCase.GetHashCode(obj.Target));
    }

    private sealed class TrackedEntry(EntryKey key, string target, DateTimeOffset firstSeenUtc)
    {
        public EntryKey Key { get; } = key;
        public string Target { get; } = target;
        public DateTimeOffset FirstSeenUtc { get; } = firstSeenUtc;
        public DateTimeOffset LastSeenUtc { get; set; } = firstSeenUtc;
        public long Count { get; set; } = 1;
        public bool Resolved { get; set; }
        public DateTimeOffset? ResolvedAtUtc { get; set; }
    }
}
