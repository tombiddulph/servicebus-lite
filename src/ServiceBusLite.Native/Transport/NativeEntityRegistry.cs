using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;

namespace ServiceBusLite.Native.Transport;

internal sealed record NativeEntityBinding(
    string EntityName,
    long Generation,
    MessageQueue RootQueue,
    MessageQueue Queue,
    bool IsDeadLetter,
    bool AllowSend,
    bool IsTransferDeadLetter = false)
{
    public string Address => IsTransferDeadLetter
        ? $"{EntityName}/$transfer/$deadletterqueue"
        : IsDeadLetter
            ? $"{EntityName}/$deadletterqueue"
            : EntityName;

    public bool CanSend =>
        !IsDeadLetter && AllowSend &&
        RootQueue.Options.Status is MessagingStatus.Active or MessagingStatus.ReceiveDisabled;

    public bool CanReceive =>
        RootQueue.Options.Status is MessagingStatus.Active or MessagingStatus.SendDisabled;

    public bool RequiresSession => Queue.RequiresSession;
}

internal enum NativeEntityChangeKind
{
    Added,
    Updated,
    Deleted
}

internal sealed record NativeEntityChange(
    NativeEntityChangeKind Kind,
    string EntityName,
    long Generation,
    NativeEntityBinding? Previous,
    NativeEntityBinding? Current,
    MessagingStatus? PreviousStatus,
    MessagingStatus? CurrentStatus);

internal sealed class NativeEntityRegistry
{
    internal Broker.Diagnostics.DiagnosticHistory? History { get; init; }
    private sealed record Entry(
        NativeEntityBinding Binding,
        MessageQueue DeadLetterQueue,
        MessageQueue TransferDeadLetterQueue);

    private readonly object _gate = new();
    private readonly Dictionary<string, Entry> _entries = [with(StringComparer.OrdinalIgnoreCase)];
    private volatile Dictionary<string, NativeEntityBinding> _bindingsByName =
        [with(StringComparer.OrdinalIgnoreCase)];
    private long _nextGeneration;
    private long _topologyVersion;

    internal IReadOnlyDictionary<string, NativeEntityBinding> BindingsByName => _bindingsByName;
    internal long TopologyVersion => Volatile.Read(ref _topologyVersion);
    internal RoutingVersion RoutingVersion { get; } = new();

    internal event Action<NativeEntityChange>? Changed;

    private List<NativeEntityChange>? _pendingChanges;

    // Called with the existing queue locks held. Keep staged bindings private and
    // never call link handlers while holding the registry gate.
    internal void BeginReload()
    {
        Monitor.Enter(_gate);
        _pendingChanges = [];
    }

    internal List<NativeEntityChange> EndReload()
    {
        var changes = _pendingChanges!;
        _pendingChanges = null;
        Monitor.Exit(_gate);
        return changes;
    }

    internal void PublishReload(List<NativeEntityChange> changes)
    {
        foreach (var change in changes)
        {
            Changed?.Invoke(change);
        }
    }

    private void Notify(NativeEntityChange change)
    {
        if (Monitor.IsEntered(_gate) && _pendingChanges is { } changes)
        {
            changes.Add(change);
            return;
        }

        Changed?.Invoke(change);
    }

    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count;
            }
        }
    }

    internal NativeEntityBinding Register(string name, MessageQueue queue, bool allowSend = true)
    {
        ArgumentNullException.ThrowIfNull(queue);
        if (!NativeAddress.TryNormalize(name, out string normalized))
        {
            throw new ArgumentException("An entity name is required.", nameof(name));
        }

        if (NativeAddress.IsCbs(normalized) || NativeAddress.IsManagement(normalized) ||
            NativeAddress.TrySplitDeadLetter(normalized, out _))
        {
            throw new ArgumentException($"'{name}' is a reserved AMQP address.", nameof(name));
        }

        if (queue.IsDeadLetterQueue)
        {
            throw new ArgumentException("A dead-letter queue cannot be registered as an entity.", nameof(queue));
        }

        MessageQueue deadLetter = queue.DeadLetterQueue;
        NativeEntityChange change;
        lock (_gate)
        {
            if (_entries.ContainsKey(normalized))
            {
                throw new InvalidOperationException($"Entity '{normalized}' is already registered.");
            }

            long generation = ++_nextGeneration;
            var binding = new NativeEntityBinding(normalized, generation, queue, queue, IsDeadLetter: false, allowSend);
            var transferDeadLetter = new MessageQueue(
                $"{normalized}/$transfer/$deadletterqueue",
                new QueueOptions { RequiresSession = queue.Options.RequiresSession },
                queue.Clock)
            {
                History = queue.History ?? History
            };
            var entry = new Entry(binding, deadLetter, transferDeadLetter);
            _entries.Add(normalized, entry);
            var updatedBindings = new Dictionary<string, NativeEntityBinding>(_bindingsByName, StringComparer.OrdinalIgnoreCase)
            {
                [normalized] = binding
            };
            _bindingsByName = updatedBindings;
            Interlocked.Increment(ref _topologyVersion);
            RoutingVersion.Bump();
            change = new NativeEntityChange(
                NativeEntityChangeKind.Added,
                normalized,
                generation,
                null,
                binding,
                null,
                queue.Options.Status);
        }

        Notify(change);
        return change.Current!;
    }

    internal NativeEntityBinding Update(string name, QueueOptions options, long? expectedGeneration = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (!NativeAddress.TryNormalize(name, out string normalized))
        {
            throw new ArgumentException("An entity name is required.", nameof(name));
        }

        NativeEntityChange change;
        lock (_gate)
        {
            if (!_entries.TryGetValue(normalized, out Entry? entry))
            {
                throw new KeyNotFoundException($"Entity '{normalized}' is not registered.");
            }

            if (expectedGeneration.HasValue && entry.Binding.Generation != expectedGeneration.Value)
            {
                throw new InvalidOperationException("The entity generation has changed.");
            }

            MessagingStatus previousStatus = entry.Binding.RootQueue.Options.Status;
            entry.Binding.RootQueue.UpdateOptions(options);
            entry.TransferDeadLetterQueue.UpdateOptions(new QueueOptions
            {
                RequiresSession = options.RequiresSession
            });
            MessagingStatus currentStatus = entry.Binding.RootQueue.Options.Status;
            Interlocked.Increment(ref _topologyVersion);
            RoutingVersion.Bump();
            change = new NativeEntityChange(
                NativeEntityChangeKind.Updated,
                entry.Binding.EntityName,
                entry.Binding.Generation,
                entry.Binding,
                entry.Binding,
                previousStatus,
                currentStatus);
        }

        Notify(change);
        return change.Current!;
    }

    internal void NotifyUpdated(NativeEntityBinding binding, MessagingStatus previous)
    {
        Interlocked.Increment(ref _topologyVersion);
        RoutingVersion.Bump();
        Notify(new NativeEntityChange(NativeEntityChangeKind.Updated, binding.EntityName,
            binding.Generation, binding, binding, previous, binding.RootQueue.Options.Status));
    }

    internal bool Delete(string name, long? expectedGeneration = null)
    {
        if (!NativeAddress.TryNormalize(name, out string normalized))
        {
            throw new ArgumentException("An entity name is required.", nameof(name));
        }

        NativeEntityChange? change = null;
        lock (_gate)
        {
            if (!_entries.TryGetValue(normalized, out Entry? entry))
            {
                return false;
            }

            if (expectedGeneration.HasValue && entry.Binding.Generation != expectedGeneration.Value)
            {
                return false;
            }

            _entries.Remove(normalized);
            var updatedBindings = new Dictionary<string, NativeEntityBinding>(_bindingsByName, StringComparer.OrdinalIgnoreCase);
            updatedBindings.Remove(normalized);
            _bindingsByName = updatedBindings;
            Interlocked.Increment(ref _topologyVersion);
            RoutingVersion.Bump();
            change = new NativeEntityChange(
                NativeEntityChangeKind.Deleted,
                entry.Binding.EntityName,
                entry.Binding.Generation,
                entry.Binding,
                null,
                entry.Binding.RootQueue.Options.Status,
                null);
        }

        Notify(change);
        return true;
    }

    internal bool TryGet(string address, out NativeEntityBinding binding)
    {
        binding = null!;
        if (!NativeAddress.TryNormalize(address, out string normalized))
        {
            return false;
        }

        bool isDeadLetter = NativeAddress.TrySplitDeadLetter(normalized, out string parent, out bool isTransferDeadLetter);
        string lookup = isDeadLetter ? parent : normalized;
        lock (_gate)
        {
            if (!_entries.TryGetValue(lookup, out Entry? entry))
            {
                return false;
            }

            binding = isDeadLetter
                ? entry.Binding with
                {
                    Queue = isTransferDeadLetter ? entry.TransferDeadLetterQueue : entry.DeadLetterQueue,
                    IsDeadLetter = true,
                    IsTransferDeadLetter = isTransferDeadLetter,
                    AllowSend = false,
                }
                : entry.Binding;
            return true;
        }
    }

    internal bool IsCurrent(NativeEntityBinding binding)
    {
        ArgumentNullException.ThrowIfNull(binding);
        return _bindingsByName.TryGetValue(binding.EntityName, out NativeEntityBinding? current) &&
            current.Generation == binding.Generation &&
            ReferenceEquals(current.RootQueue, binding.RootQueue);
    }

    internal IReadOnlyList<NativeEntityBinding> Snapshot()
    {
        return [.. _bindingsByName.Values
            .OrderBy(binding => binding.EntityName, StringComparer.OrdinalIgnoreCase)];
    }
}
