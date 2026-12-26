using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Administration;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;

namespace ServiceBusLite.Testing;

public sealed class ServiceBusLiteOptions
{
    public string? DatabasePath { get; set; }
    public string? ConfigurationPath { get; set; }
    public DateTimeOffset? InitialTime { get; set; }
    public bool WatchConfiguration { get; set; }
    public bool AllowConfigurationEdits { get; set; }
    /// <summary>Opts in to synthetic fault injection. Disabled by default; never enabled implicitly.</summary>
    public bool EnableFaultInjection { get; set; }
    /// <summary>Deterministic seed for probabilistic fault rules.</summary>
    public int FaultInjectionSeed { get; set; } = 1;
    /// <summary>Optional initial fault rules applied when fault injection is enabled.</summary>
    public IReadOnlyList<SaveFaultRule>? FaultRules { get; set; }


    /// <summary>
    /// Record lightweight in-memory message flow traces for <see cref="ServiceBusLiteHost.GetMessageFlow"/>.
    /// Enabled by default for test hosts and has no effect on standalone broker processes.
    /// </summary>
    public bool EnableFlowTracing { get; set; } = true;
}

/// <summary>Owns an isolated broker and two loopback listeners for one test fixture.</summary>
public sealed class ServiceBusLiteHost : IAsyncDisposable
{
    private static readonly TimeSpan DefaultWaitTimeout = TimeSpan.FromSeconds(5);

    private readonly AmqpHost _broker;
    private readonly NativeAdministrationServer _server;
    private readonly TimeProvider _clock;
    private readonly string? _configurationPath;
    private readonly ConfigFileWatcher? _configurationWatcher;
    private readonly Lock _warningsGate = new();
    private readonly List<string> _configurationWarnings = [];
    private readonly Lock _scenariosGate = new();
    private readonly HashSet<string> _activeScenarioEntities = [with(StringComparer.OrdinalIgnoreCase)];
    private int _disposed;

    private ServiceBusLiteHost(AmqpHost broker, int port, NativeAdministrationServer server, TimeProvider clock,
        string? configurationPath, bool watchConfiguration)
    {
        _broker = broker;
        _server = server;
        _clock = clock;
        _configurationPath = configurationPath;
        if (watchConfiguration)
        {
            _configurationWatcher = new ConfigFileWatcher(configurationPath!, server.Store, RecordWarning);
        }

        ConnectionString = Connection(port);
        AdministrationConnectionString = Connection(server.Port);
        Administration = new ServiceBusAdministrationClient(AdministrationConnectionString);
        _configurationWatcher?.Start();
    }

    public string ConnectionString { get; }
    public string AdministrationConnectionString { get; }
    public ServiceBusAdministrationClient Administration { get; }
    public DateTimeOffset UtcNow => _clock.GetUtcNow();
    public IReadOnlyList<string> ConfigurationWarnings
    {
        get
        {
            lock (_warningsGate)
            {
                return [.. _configurationWarnings];
            }
        }
    }

    /// <summary>Whether this host records message flow traces.</summary>
    public bool FlowTracingEnabled => _broker.FlowTracker is not null;

    public static async Task<ServiceBusLiteHost> StartAsync(
        Action<ServiceBusLiteOptions>? configure = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var options = new ServiceBusLiteOptions();
        configure?.Invoke(options);
        if (options.WatchConfiguration && options.ConfigurationPath is null)
        {
            throw new InvalidOperationException("Set ConfigurationPath when WatchConfiguration is enabled.");
        }

        if (!options.EnableFaultInjection && options.FaultRules is { Count: > 0 })
        {
            throw new InvalidOperationException(
                "Set EnableFaultInjection = true before configuring fault rules.");
        }

        FaultInjectionOptions? faultOptions = options.EnableFaultInjection
            ? new FaultInjectionOptions
            {
                Enabled = true,
                Seed = options.FaultInjectionSeed,
                Rules = options.FaultRules
            }
            : null;
        TimeProvider clock = options.InitialTime is { } start ? new ManualClock(start) : TimeProvider.System;
        var store = new QueueMetadataStore(options.DatabasePath)
        {
            Clock = clock,
            AllowConfigurationEdits = options.AllowConfigurationEdits
        };
        try
        {
            if (options.ConfigurationPath is { } path)
            {
                var config = ConfigJsonParser.Parse(await File.ReadAllTextAsync(path, cancellationToken));
                store.SeedQueues(config, message =>
                {
                    // Partitioning is accepted as compatibility metadata and warns by design.
                    if (!message.Contains("is not simulated", StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(message);
                    }
                });
            }

            // The loopback listener requires an explicit port. Retry if another process wins the bind.
            for (var attempt = 0; ; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var port = GetAvailablePort();
                var broker = new AmqpHost(port, store, timeProvider: clock,
                    faultInjection: faultOptions, enableFlowTracing: options.EnableFlowTracing);
                try
                {
                    broker.Start();
                }
                catch (Exception ex) when (attempt < 9 &&
                    ex.GetBaseException() is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
                {
                    broker.Dispose();
                    continue;
                }
                catch
                {
                    broker.Dispose();
                    throw;
                }

                NativeAdministrationServer? server = null;
                try
                {
                    server = await NativeAdministrationServer.StartAsync(store, cancellationToken,
                        isReady: () => broker.IsReady, prometheusEnabled: false,
                        hooks: new NativeAdministrationHooks
                        {
                            StartOperation = NativeTelemetry.StartHttpOperation,
                            Faults = broker.Faults
                        });
                    return new ServiceBusLiteHost(broker, port, server, clock, options.ConfigurationPath,
                        options.WatchConfiguration);
                }
                catch
                {
                    if (server is not null)
                    {
                        await server.DisposeAsync();
                    }

                    broker.Dispose();
                    throw;
                }
            }
        }
        catch
        {
            store.Dispose();
            throw;
        }
    }

    /// <summary>Deterministically applies the current ConfigurationPath file without waiting for file watcher events.</summary>
    public async Task<ConfigurationReloadResult> ReloadConfigurationAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (_configurationPath is null)
        {
            throw new InvalidOperationException("Set ConfigurationPath before reloading configuration.");
        }

        return await ConfigurationReloader.ReloadFileAsync(_configurationPath, _server.Store, RecordWarning, null,
            cancellationToken);
    }

    public ServiceBusClient CreateClient(ServiceBusClientOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        return new ServiceBusClient(ConnectionString, options ?? new ServiceBusClientOptions());
    }

    /// <summary>Advances broker UTC deadlines. Network and SDK timeouts still use real time.</summary>
    public void AdvanceTime(TimeSpan elapsed)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (_clock is not ManualClock clock)
        {
            throw new InvalidOperationException("Set InitialTime when starting the host to enable manual time.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(elapsed, TimeSpan.Zero);
        clock.Advance(elapsed);
        _broker.AdvanceTime();
    }

    /// <summary>Lists configured fault rules, including observed trigger counts.</summary>
    public IReadOnlyList<FaultRule> GetFaultRules() => RequireFaults().GetRules().Rules;

    /// <summary>Adds a fault rule. Requires EnableFaultInjection on the host.</summary>
    public FaultRule AddFaultRule(SaveFaultRule rule)
    {
        FaultRuleSet result = RequireFaults().AddRule(rule);
        return result.Rules[^1];
    }

    /// <summary>Convenience helper for adding one synthetic fault rule.</summary>
    public FaultRule InjectFault(FaultOperation operation, FaultType type, string? entityPath = null,
        double probability = 1.0, int? maxTriggers = null, int delayMilliseconds = 0,
        DateTimeOffset? activeFromUtc = null, DateTimeOffset? activeUntilUtc = null) =>
        AddFaultRule(new SaveFaultRule(null, entityPath, operation, type, probability, maxTriggers,
            delayMilliseconds, activeFromUtc, activeUntilUtc));

    /// <summary>Removes one rule by id. Returns false when no rule has that id.</summary>
    public bool RemoveFaultRule(string id)
    {
        try
        {
            RequireFaults().RemoveRule(id);
            return true;
        }
        catch (ManagementException ex) when (ex.Error == ManagementError.NotFound)
        {
            return false;
        }
    }

    /// <summary>Removes every fault rule.</summary>
    public void ClearFaultRules() => RequireFaults().ClearRules();

    /// <summary>
    /// Starts a named, reusable <see cref="FaultScenario"/> scoped to this host and <paramref name="entity"/>.
    /// Requires <see cref="ServiceBusLiteOptions.EnableFaultInjection"/> to be enabled explicitly.
    /// </summary>
    public FaultScenarioRun StartFaultScenario(
        FaultScenario scenario,
        TestEntity entity,
        bool verifyOnDispose = false,
        bool allowUnexpectedOperations = true,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(scenario);
        if (scenario.Steps.Count == 0)
        {
            throw new InvalidOperationException(
                $"Fault scenario '{scenario.Name}' must define at least one step before starting.");
        }

        if (string.IsNullOrWhiteSpace(entity.Path))
        {
            throw new ArgumentException("A target entity path is required.", nameof(entity));
        }

        cancellationToken.ThrowIfCancellationRequested();
        NativeFaultManager faults = RequireFaults();
        string normalizedEntity = FaultRuleValidation.NormalizeEntityPath(entity.Path)
            ?? throw new ArgumentException("A concrete target entity path is required.", nameof(entity));

        lock (_scenariosGate)
        {
            if (!_activeScenarioEntities.Add(normalizedEntity))
            {
                throw new InvalidOperationException(
                    $"A fault scenario is already active for entity '{entity.Path}'. Dispose the active run before starting another.");
            }
        }

        try
        {
            return new FaultScenarioRun(
                faults,
                scenario,
                entity.Path,
                normalizedEntity,
                () => ReleaseScenarioEntity(normalizedEntity),
                verifyOnDispose,
                allowUnexpectedOperations,
                cancellationToken);
        }
        catch
        {
            ReleaseScenarioEntity(normalizedEntity);
            throw;
        }
    }

    /// <summary>
    /// Starts a named, reusable <see cref="FaultScenario"/> scoped to a topic subscription on this host.
    /// Requires <see cref="ServiceBusLiteOptions.EnableFaultInjection"/> to be enabled explicitly.
    /// </summary>
    public FaultScenarioRun StartFaultScenario(
        FaultScenario scenario,
        string topic,
        string subscription,
        bool verifyOnDispose = false,
        bool allowUnexpectedOperations = true,
        CancellationToken cancellationToken = default) =>
        StartFaultScenario(
            scenario,
            new TestEntity(topic, subscription),
            verifyOnDispose,
            allowUnexpectedOperations,
            cancellationToken);

    /// <summary>
    /// Runs <paramref name="action"/> under a scoped <see cref="FaultScenario"/>, always cleaning up
    /// scenario rules on completion, failure, or cancellation, and verifying that all scenario steps
    /// were consumed when <paramref name="action"/> completes normally.
    /// </summary>
    public async Task<FaultScenarioReport> RunFaultScenarioAsync(
        FaultScenario scenario,
        TestEntity entity,
        Func<CancellationToken, Task> action,
        bool allowUnexpectedOperations = true,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        using FaultScenarioRun run = StartFaultScenario(
            scenario,
            entity,
            verifyOnDispose: false,
            allowUnexpectedOperations,
            cancellationToken);
        await action(cancellationToken).ConfigureAwait(false);
        run.Dispose();
        return run.AssertCompleted(allowUnexpectedOperations);
    }

    /// <summary>
    /// Runs <paramref name="action"/> under a scoped <see cref="FaultScenario"/> targeting a topic
    /// subscription, cleaning up on completion or cancellation and verifying unconsumed steps.
    /// </summary>
    public Task<FaultScenarioReport> RunFaultScenarioAsync(
        FaultScenario scenario,
        string topic,
        string subscription,
        Func<CancellationToken, Task> action,
        bool allowUnexpectedOperations = true,
        CancellationToken cancellationToken = default) =>
        RunFaultScenarioAsync(
            scenario,
            new TestEntity(topic, subscription),
            action,
            allowUnexpectedOperations,
            cancellationToken);

    private void ReleaseScenarioEntity(string normalizedEntity)
    {
        lock (_scenariosGate)
        {
            _activeScenarioEntities.Remove(normalizedEntity);
        }
    }

    private NativeFaultManager RequireFaults() =>
        _broker.Faults ?? throw new NotSupportedException(
            "Fault injection is disabled. Set EnableFaultInjection = true to opt in.");

    /// <summary>Saves the current topology and messaging state under a validated snapshot name.</summary>
    public async Task SnapshotAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        await _broker.SaveSnapshotAsync(name, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Replaces live broker state with a saved snapshot, releasing transient locks and handles.</summary>
    public async Task RestoreAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        _broker.FlowTracker?.NotifyInvalidated("Broker state was restored while flow recording was active.");
        await _broker.RestoreSnapshotAsync(name, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteSnapshotAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        await _broker.DeleteSnapshotAsync(name, cancellationToken).ConfigureAwait(false);
    }

    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        return _broker.ListSnapshotsAsync(cancellationToken);
    }

    /// <summary>
    /// Returns a non-consuming snapshot of all messages in a queue, subscription, or dead-letter
    /// subqueue. Reading never locks messages and never increments delivery count.
    /// </summary>
    public IReadOnlyList<InspectedMessage> GetMessages(
        TestEntity entity,
        TestSubQueue subQueue = TestSubQueue.Main)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        MessageQueue queue = ResolveQueue(entity, subQueue);
        return ReadMessages(queue);
    }

    public IReadOnlyList<InspectedMessage> GetMessages(
        string topic,
        string subscription,
        TestSubQueue subQueue = TestSubQueue.Main) =>
        GetMessages(new TestEntity(topic, subscription), subQueue);

    public Task<IReadOnlyList<InspectedMessage>> GetMessagesAsync(
        TestEntity entity,
        TestSubQueue subQueue = TestSubQueue.Main,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(GetMessages(entity, subQueue));
    }

    public Task<IReadOnlyList<InspectedMessage>> GetMessagesAsync(
        string topic,
        string subscription,
        TestSubQueue subQueue = TestSubQueue.Main,
        CancellationToken cancellationToken = default) =>
        GetMessagesAsync(new TestEntity(topic, subscription), subQueue, cancellationToken);

    /// <summary>
    /// Waits for the first message matching <paramref name="predicate"/> on the selected entity
    /// and subqueue. The wait is driven by broker state notifications and wakes when
    /// <see cref="AdvanceTime"/> activates schedules or moves expired messages to dead letters.
    /// </summary>
    public async Task<InspectedMessage> WaitForMessageAsync(
        TestEntity entity,
        Func<InspectedMessage, bool>? predicate = null,
        TimeSpan? timeout = null,
        TestSubQueue subQueue = TestSubQueue.Main,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        cancellationToken.ThrowIfCancellationRequested();
        TimeSpan budget = ValidateTimeout(timeout);
        MessageQueue queue = ResolveQueue(entity, subQueue);
        string display = subQueue == TestSubQueue.DeadLetter
            ? $"{entity.Path} (DeadLetter)"
            : entity.Path;
        long start = Stopwatch.GetTimestamp();

        while (true)
        {
            long version = queue.ChangeVersion;
            IReadOnlyList<InspectedMessage> messages = ReadMessages(queue);
            foreach (InspectedMessage message in messages)
            {
                if (predicate is null || predicate(message))
                {
                    return message;
                }
            }

            if (budget == TimeSpan.Zero)
            {
                throw WaitTimedOut(entity, display, budget, predicate is null);
            }

            TimeSpan remaining = Remaining(budget, start);
            if (remaining <= TimeSpan.Zero)
            {
                throw WaitTimedOut(entity, display, budget, predicate is null);
            }

            await queue.WaitForChangeAsync(version, remaining, cancellationToken).ConfigureAwait(false);
        }
    }

    public Task<InspectedMessage> WaitForMessageAsync(
        string topic,
        string subscription,
        Func<InspectedMessage, bool>? predicate = null,
        TimeSpan? timeout = null,
        TestSubQueue subQueue = TestSubQueue.Main,
        CancellationToken cancellationToken = default) =>
        WaitForMessageAsync(new TestEntity(topic, subscription), predicate, timeout, subQueue, cancellationToken);

    /// <summary>
    /// Waits for <paramref name="messageId"/> in the entity's dead-letter queue, optionally
    /// verifying its dead-letter reason, and returns the inspected dead-letter message.
    /// </summary>
    public async Task<InspectedMessage> AssertDeadLetteredAsync(
        TestEntity entity,
        string messageId,
        string? expectedReason = null,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();
        TimeSpan budget = ValidateTimeout(timeout);
        MessageQueue main = ResolveQueue(entity, TestSubQueue.Main);
        MessageQueue deadLetter = ResolveQueue(entity, TestSubQueue.DeadLetter);
        long start = Stopwatch.GetTimestamp();

        while (true)
        {
            long version = deadLetter.ChangeVersion;
            IReadOnlyList<InspectedMessage> deadLetters = ReadMessages(deadLetter);
            InspectedMessage[] matches = [.. deadLetters.Where(message =>
                string.Equals(message.MessageId, messageId, StringComparison.Ordinal))];
            if (matches.Length > 0)
            {
                if (expectedReason is null)
                {
                    return matches[0];
                }

                foreach (InspectedMessage match in matches)
                {
                    if (string.Equals(match.DeadLetterReason, expectedReason, StringComparison.Ordinal))
                    {
                        return match;
                    }
                }

                string actual = string.Join(", ", matches.Select(match =>
                    match.DeadLetterReason is null ? "<null>" : $"'{match.DeadLetterReason}'"));
                throw new InvalidOperationException(
                    $"Message '{messageId}' was dead-lettered on '{entity.Path}' with reason {actual}, " +
                    $"but expected '{expectedReason}'. Dead-letter description: '{matches[0].DeadLetterErrorDescription ?? "<null>"}'. " +
                    $"Current entity state: {DescribeEntity(entity)}.");
            }

            TimeSpan remaining = budget == TimeSpan.Zero ? TimeSpan.Zero : Remaining(budget, start);
            if (remaining <= TimeSpan.Zero)
            {
                IReadOnlyList<InspectedMessage> mainMessages = ReadMessages(main);
                InspectedMessage? stillQueued = mainMessages.FirstOrDefault(message =>
                    string.Equals(message.MessageId, messageId, StringComparison.Ordinal));
                if (stillQueued is not null)
                {
                    throw new InvalidOperationException(
                        $"Message '{messageId}' was not found in the dead-letter queue of '{entity.Path}' " +
                        $"after {budget}; it is still in the main queue (sequence {stillQueued.SequenceNumber}, " +
                        $"state {stillQueued.State}, delivery count {stillQueued.DeliveryCount}). " +
                        $"Current entity state: {DescribeEntity(entity)}.");
                }

                throw new InvalidOperationException(
                    $"Message '{messageId}' was not found in the dead-letter queue of '{entity.Path}' " +
                    $"after {budget}. Current entity state: {DescribeEntity(entity)}.");
            }

            await deadLetter.WaitForChangeAsync(version, remaining, cancellationToken).ConfigureAwait(false);
        }
    }

    public Task<InspectedMessage> AssertDeadLetteredAsync(
        string topic,
        string subscription,
        string messageId,
        string? expectedReason = null,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        // A three-string call can also be (queue/subscription path, messageId, expectedReason).
        // Distinguish the forms by whether the first argument names a live topic.
        if (!_broker.Routing.TryGetTopic(topic, out _))
        {
            return AssertDeadLetteredAsync(new TestEntity(topic), subscription, messageId, timeout, cancellationToken);
        }

        return AssertDeadLetteredAsync(new TestEntity(topic, subscription), messageId, expectedReason, timeout,
            cancellationToken);
    }

    /// <summary>Returns the recorded flow trace for a message, including routing and forwarding hops.</summary>
    public MessageFlowTrace GetMessageFlow(string messageId)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ServiceBusLite.Broker.Diagnostics.MessageFlowTracker tracker = RequireFlowTracker();
        if (!tracker.TryGetTrace(messageId, out ServiceBusLite.Broker.Diagnostics.MessageFlowTracker.FlowTrace trace))
        {
            throw new InvalidOperationException(
                $"No message flow was recorded for message id '{messageId}'. " +
                $"Known message ids: {FormatKnownMessageIds(tracker)}.");
        }

        return MapFlow(trace);
    }

    public bool TryGetMessageFlow(string messageId, out MessageFlowTrace trace)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        if (_broker.FlowTracker is { } tracker &&
            tracker.TryGetTrace(messageId, out ServiceBusLite.Broker.Diagnostics.MessageFlowTracker.FlowTrace raw))
        {
            trace = MapFlow(raw);
            return true;
        }

        trace = null!;
        return false;
    }

    public IReadOnlyList<MessageFlowTrace> GetMessageFlows()
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ServiceBusLite.Broker.Diagnostics.MessageFlowTracker tracker = RequireFlowTracker();
        return Array.AsReadOnly([.. tracker.GetTraces().Select(MapFlow)]);
    }

    /// <summary>
    /// Waits for a message flow trace to appear (or satisfy <paramref name="predicate"/>) and returns it.
    /// </summary>
    public async Task<MessageFlowTrace> TraceMessageFlowAsync(
        string messageId,
        Func<MessageFlowTrace, bool>? predicate = null,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();
        TimeSpan budget = ValidateTimeout(timeout);
        ServiceBusLite.Broker.Diagnostics.MessageFlowTracker tracker = RequireFlowTracker();
        long start = Stopwatch.GetTimestamp();

        while (true)
        {
            long version = tracker.Version;
            if (tracker.TryGetTrace(messageId, out ServiceBusLite.Broker.Diagnostics.MessageFlowTracker.FlowTrace raw))
            {
                MessageFlowTrace mapped = MapFlow(raw);
                if (predicate is null || predicate(mapped))
                {
                    return mapped;
                }
            }

            TimeSpan remaining = budget == TimeSpan.Zero ? TimeSpan.Zero : Remaining(budget, start);
            if (remaining <= TimeSpan.Zero)
            {
                string progress = tracker.TryGetTrace(messageId, out ServiceBusLite.Broker.Diagnostics.MessageFlowTracker.FlowTrace current)
                    ? $"Current trace: {current}"
                    : $"Known message ids: {FormatKnownMessageIds(tracker)}";
                throw new TimeoutException(
                    $"Timed out after {budget} waiting for flow of message '{messageId}' to satisfy the condition. {progress}.");
            }

            await tracker.WaitForChangeAsync(version, remaining, cancellationToken).ConfigureAwait(false);
        }
    }

    public Task<MessageFlowTrace> TraceMessageFlowAsync(
        string messageId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default) =>
        TraceMessageFlowAsync(messageId, predicate: null, timeout, cancellationToken);

    /// <summary>
    /// Starts an opt-in, bounded recording scope that captures normalized message flows occurring
    /// while the scope is active. Flow recordings exclude message payloads and are separate from
    /// restorable broker snapshots.
    /// </summary>
    public MessageFlowRecordingScope StartFlowRecording(MessageFlowRecordingOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ServiceBusLite.Broker.Diagnostics.MessageFlowTracker tracker = RequireFlowTracker();
        return new MessageFlowRecordingScope(tracker, options ?? new MessageFlowRecordingOptions());
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _broker.FlowTracker?.NotifyInvalidated("Host was disposed before the flow recording was stopped.");
        _configurationWatcher?.Dispose();
        using var store = _server.Store;
        using var broker = _broker;
        await _server.DisposeAsync();
    }

    private void RecordWarning(string message)
    {
        lock (_warningsGate)
        {
            _configurationWarnings.Add(message);
        }
    }

    private MessageQueue ResolveQueue(TestEntity entity, TestSubQueue subQueue)
    {
        if (entity.Path is null || string.IsNullOrWhiteSpace(entity.Path))
        {
            throw new ArgumentException("An entity path is required.", nameof(entity));
        }

        if (!Enum.IsDefined(subQueue))
        {
            throw new ArgumentOutOfRangeException(nameof(subQueue));
        }

        if (!_broker.Registry.TryGet(entity.Path, out var binding) || binding.IsDeadLetter)
        {
            throw new InvalidOperationException(
                $"Entity '{entity.Path}' was not found in this broker host. Create it before inspecting messages.");
        }

        if (binding.RootQueue.TopicName is not null)
        {
            throw new InvalidOperationException(
                $"Entity '{entity.Path}' is a topic. Inspect a queue or subscription instead.");
        }

        MessageQueue queue = binding.RootQueue;
        return subQueue == TestSubQueue.DeadLetter ? queue.DeadLetterQueue : queue;
    }

    private IReadOnlyList<InspectedMessage> ReadMessages(MessageQueue queue)
    {
        using var scope = _broker.Routing.LockForwardingClosure(queue);
        return MessageInspector.ReadQueue(queue);
    }

    private TimeoutException WaitTimedOut(TestEntity entity, string display, TimeSpan budget, bool anyMessage)
    {
        string expectation = anyMessage ? "a message" : "a matching message";
        return new TimeoutException(
            $"Timed out after {budget} waiting for {expectation} on '{display}'. " +
            $"Current entity state: {DescribeEntity(entity)}.");
    }

    private string DescribeEntity(TestEntity entity)
    {
        if (!_broker.Registry.TryGet(entity.Path, out var binding) || binding.IsDeadLetter ||
            binding.RootQueue.TopicName is not null)
        {
            return $"'{entity.Path}' (entity no longer exists)";
        }

        MessageQueue queue = binding.RootQueue;
        using var scope = _broker.Routing.LockForwardingClosure(queue);
        QueueSnapshot main = queue.Inspect(maxMessages: 100);
        QueueSnapshot deadLetter = queue.DeadLetterQueue.Inspect(maxMessages: 100);
        return $"'{entity.Path}': main {DescribeSnapshot(main)}; dead-letter {DescribeSnapshot(deadLetter)}";
    }

    private static string DescribeSnapshot(QueueSnapshot snapshot)
    {
        QueueCounts counts = snapshot.Counts;
        string summary = $"total={counts.Total} (Active={counts.Active}, Locked={counts.Locked}, " +
            $"Deferred={counts.Deferred}, Scheduled={counts.Scheduled})";
        if (snapshot.Messages.Count == 0)
        {
            return summary;
        }

        string messages = string.Join("; ", snapshot.Messages.Take(10).Select(message =>
            $"seq={message.SequenceNumber} id='{message.MessageId}' state={message.State} " +
            $"deliveryCount={message.DeliveryCount}" +
            (message.DeadLetterReason is null ? string.Empty : $" reason='{message.DeadLetterReason}'")));
        if (snapshot.Messages.Count > 10)
        {
            messages += "; ...";
        }

        return $"{summary}, messages=[{messages}]";
    }

    private ServiceBusLite.Broker.Diagnostics.MessageFlowTracker RequireFlowTracker() =>
        _broker.FlowTracker ?? throw new InvalidOperationException(
            "Message flow tracing is disabled for this host. Start the host with ServiceBusLiteOptions.EnableFlowTracing = true.");

    private static string FormatKnownMessageIds(ServiceBusLite.Broker.Diagnostics.MessageFlowTracker tracker)
    {
        IReadOnlyList<string> ids = tracker.GetKnownMessageIds();
        if (ids.Count == 0)
        {
            return "<none>";
        }

        return string.Join(", ", ids.Take(20).Select(id => $"'{id}'")) +
            (ids.Count > 20 ? $", ... ({ids.Count} total)" : string.Empty);
    }

    private static MessageFlowTrace MapFlow(ServiceBusLite.Broker.Diagnostics.MessageFlowTracker.FlowTrace trace)
    {
        var steps = new MessageFlowStep[trace.Steps.Count];
        for (int index = 0; index < steps.Length; index++)
        {
            steps[index] = MapStep(trace.Steps[index]);
        }

        return new MessageFlowTrace(
            trace.FlowId,
            trace.MessageId,
            trace.CorrelationId,
            Array.AsReadOnly(trace.MessageIds.ToArray()),
            Array.AsReadOnly(steps));
    }

    private static MessageFlowStep MapStep(ServiceBusLite.Broker.Diagnostics.MessageFlowTracker.FlowStep step) =>
        new(
            step.TimestampUtc,
            MapKind(step.Kind),
            step.FlowId,
            step.MessageId,
            step.CorrelationId,
            step.SourceEntity,
            step.TargetEntity,
            step.Topic,
            step.Subscription,
            step.RuleName,
            step.Action,
            step.SequenceNumber,
            step.Reason,
            step.Detail);

    private static MessageFlowStepKind MapKind(ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind kind) => kind switch
    {
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Published => MessageFlowStepKind.Published,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.RuleMatched => MessageFlowStepKind.RuleMatched,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Forwarded => MessageFlowStepKind.Forwarded,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.DeadLetterForwarded => MessageFlowStepKind.DeadLetterForwarded,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Enqueued => MessageFlowStepKind.Enqueued,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Scheduled => MessageFlowStepKind.Scheduled,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Activated => MessageFlowStepKind.Activated,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Received => MessageFlowStepKind.Received,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.ReceivedAndDeleted => MessageFlowStepKind.ReceivedAndDeleted,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Abandoned => MessageFlowStepKind.Abandoned,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Deferred => MessageFlowStepKind.Deferred,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.DeferredRetrieved => MessageFlowStepKind.DeferredRetrieved,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Completed => MessageFlowStepKind.Completed,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.LockRenewed => MessageFlowStepKind.LockRenewed,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.LockExpired => MessageFlowStepKind.LockExpired,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Expired => MessageFlowStepKind.Expired,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.DeadLettered => MessageFlowStepKind.DeadLettered,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Cancelled => MessageFlowStepKind.Cancelled,
        ServiceBusLite.Broker.Diagnostics.MessageFlowStepKind.Removed => MessageFlowStepKind.Removed,
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unknown message flow step kind."),
    };

    private static TimeSpan ValidateTimeout(TimeSpan? timeout)
    {
        TimeSpan budget = timeout ?? DefaultWaitTimeout;
        if (budget < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be non-negative.");
        }

        return budget;
    }

    private static TimeSpan Remaining(TimeSpan budget, long start)
    {
        TimeSpan elapsed = Stopwatch.GetElapsedTime(start);
        return elapsed >= budget ? TimeSpan.Zero : budget - elapsed;
    }

    private static int GetAvailablePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        private readonly Lock _gate = new();
        private DateTimeOffset _now = start.ToUniversalTime();

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
            {
                return _now;
            }
        }

        public void Advance(TimeSpan elapsed)
        {
            lock (_gate)
            {
                _now = _now.Add(elapsed);
            }
        }
    }
}
