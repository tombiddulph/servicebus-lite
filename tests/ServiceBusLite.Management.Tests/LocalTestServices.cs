using System.Text.Json;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Management.Tests;

internal sealed class LocalTestServices : IManagementReader, IMessageSender, IRedrive, IRoutingPreview,
    IActivityReader, IActivityCapture, IMetricReader, IConfigurationPreview, IEntityManager, IRuleManager,
    IManagementReceiver, IMessageRemoval, ISnapshotManager, IFaultManager, IBrokerClockManager
{
    private readonly List<LocalTestReceiveSession> _sessions = [];
    private readonly List<LocalTestRemovalSession> _removalSessions = [];
    private readonly List<FaultRule> _faults = [];
    private readonly Lock _gate = new();
    private DateTimeOffset _manualNow = ManagementExamples.Now;

    public ManagementExamples Examples { get; } = new();
    public EntityQuery? LastEntityQuery { get; set; }
    public List<SendRequest> Sends { get; } = [];
    public SendRequest? LastPreviewRequest { get; private set; }
    public RoutingPreviewOptions? LastPreviewOptions { get; private set; }
    public Func<SendRequest, RoutingPreviewOptions, RoutingPreview>? PreviewHandler { get; set; }
    public List<MessageKey> Cancels { get; } = [];
    public List<RedriveRequest> Redrives { get; } = [];
    public Func<Task>? BeforeAcknowledgement { get; set; }
    public bool BlockSends { get; set; }
    public TaskCompletionSource SendEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource SendCancelled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public bool CaptureEnabled { get; set; }
    public bool BodyCaptureEnabled { get; set; }
    public int ClearHistoryCalls { get; set; }
    public byte[]? CapturedBody { get; set; } = [1, 2, 3];
    public IReadOnlyList<ConfigurationTarget> Definitions { get; set; } = [new("orders", true)];
    public ConfigurationTarget? LastExportTarget { get; set; }
    public int CompareCalls { get; set; }
    public int CompareBytes { get; set; }
    public DetailedSettings? LastSettings { get; set; }
    public int MetricsWindow { get; set; }
    public ManualResetEventSlim? MetricsGate { get; set; }
    public TaskCompletionSource MetricsEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource MetricsExited { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public ActivityQuery? LastActivityQuery { get; set; }
    public MessageTraceQuery? LastTraceQuery { get; set; }
    public Func<MessageTraceQuery, MessageTraceResult>? TraceHandler { get; set; }
    public DeadLetterDeliveryQuery? LastDeadLetterHistoryQuery { get; set; }
    public Func<DeadLetterDeliveryQuery, DeadLetterDeliveryHistory>? DeadLetterHistoryHandler { get; set; }
    public RuleTrial? LastTrial { get; set; }
    public int SaveRuleCalls { get; set; }
    public int DeleteRuleCalls { get; set; }
    public List<SnapshotInfo> Snapshots { get; } = [];
    public List<string> SnapshotCalls { get; } = [];
    public SnapshotInfo? LastSnapshot { get; set; }
    public MissingEntitiesSnapshot MissingEntities { get; set; } = new([], IsTruncated: false, Capacity: 128);

    public IReadOnlyList<LocalTestReceiveSession> Sessions
    {
        get
        {
            lock (_gate)
            {
                return [.. _sessions];
            }
        }
    }

    public IReadOnlyList<LocalTestRemovalSession> RemovalSessions
    {
        get
        {
            lock (_gate)
            {
                return [.. _removalSessions];
            }
        }
    }

    internal sealed record DetailedSettings(string? Value);

    public async Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
    {
        var summary = await Examples.GetBrokerAsync(cancellationToken).ConfigureAwait(false);
        lock (_gate)
        {
            return summary with { ClockMode = BrokerClockMode.Manual, BrokerUtcNow = _manualNow };
        }
    }

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
    {
        LastEntityQuery = query;
        return Examples.ListEntitiesAsync(query, cancellationToken);
    }

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
        Examples.GetCountsAsync(entity, cancellationToken);

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
        Examples.ListMessagesAsync(query, cancellationToken);

    public Guid PublicationId { get; } = Guid.NewGuid();
    public async Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
        (await Examples.GetMessageAsync(key, cancellationToken)) with { PublicationId = PublicationId };

    public async Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            Sends.Add(request);
        }

        if (BeforeAcknowledgement is { } acknowledge)
        {
            SendEntered.TrySetResult();
            using var registration = cancellationToken.Register(() => SendCancelled.TrySetResult());
            await acknowledge().ConfigureAwait(false);
            return new SendResult(request.MessageId ?? "message-1", 1);
        }

        if (BlockSends)
        {
            SendEntered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                SendCancelled.TrySetResult();
                throw;
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return new SendResult(request.MessageId ?? "message-1", 1);
    }

    public Task CancelAsync(MessageKey key, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Cancels.Add(key);
        return Task.CompletedTask;
    }

    public Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Redrives.Add(request);
        return Task.FromResult(new SendResult("redriven", 99));
    }

    public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken)
    {
        LastPreviewRequest = request;
        LastPreviewOptions = null;
        return new(ManagementExamples.Now, [new SubscriptionResult("all", 1,
            [new RuleResult("default", ImplicitDefault: true, CopyIndex: 0, [])])],
            Note: RoutingPreview.DefaultNote);
    }

    public RoutingPreview Preview(SendRequest request, RoutingPreviewOptions options,
        CancellationToken cancellationToken)
    {
        LastPreviewRequest = request;
        LastPreviewOptions = options;
        if (PreviewHandler is { } handler)
        {
            return handler(request, options);
        }

        if (!options.Recursive)
        {
            return Preview(request, cancellationToken);
        }

        return new(
            ManagementExamples.Now,
            [new SubscriptionResult("westbound", 1,
                [new RuleResult("west", ImplicitDefault: false, CopyIndex: 0,
                    [new PropertyChange("depot", null, new PropertyValue("string", "bristol"))],
                    Action: "SET depot = 'bristol'")],
                ForwardTo: "regional")],
            Recursive: true,
            Hops:
            [
                new RoutingHop(1, new RoutingEntityRef(EntityKind.Subscription, "westbound", request.Destination.Name),
                    0, "regional", EntityKind.Topic, RoutingHopOutcome.Routed,
                    Subscriptions:
                    [
                        new SubscriptionResult("bristol", 1,
                            [new RuleResult("to-bristol", ImplicitDefault: false, CopyIndex: 0, [])],
                            ForwardTo: "depot-bristol")
                    ]),
                new RoutingHop(2, new RoutingEntityRef(EntityKind.Subscription, "bristol", "regional"),
                    0, "depot-bristol", EntityKind.Queue, RoutingHopOutcome.Delivered)
            ],
            FinalDeliveries: [new RoutingDelivery(EntityKind.Queue, "depot-bristol", null, 1)],
            Issues: [],
            Truncated: false,
            Note: RoutingPreview.DefaultNote);
    }

    public ActivityStatus GetActivityStatus() =>
        new(Guid.Parse("20000000-0000-0000-0000-000000000001"), 10, 0, CaptureEnabled,
            BodyCaptureEnabled, BodyCaptureEnabled ? 1024 : 0);

    public ActivityPage ReadActivity(ActivityQuery query)
    {
        LastActivityQuery = query;
        return new([new ActivityEvent(1, ManagementExamples.Now, "Published", "orders", 42, 1,
            null, Guid.NewGuid(), null, "order-97", null)], null);
    }

    public ConnectionActivity GetConnections() =>
        new([new ActivityConnection(1, "hash", ManagementExamples.Now, ManagementExamples.Now)],
            1, [new ActivityLink(1, 1, 1, "sender", "orders", ManagementExamples.Now, 2)], false);

    public MissingEntitiesSnapshot GetMissingEntities() => MissingEntities;

    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) => CapturedBody;

    public MessageTraceResult TraceMessage(MessageTraceQuery query)
    {
        LastTraceQuery = query;
        if (TraceHandler is { } handler)
        {
            return handler(query);
        }

        var brokerId = Guid.Parse("20000000-0000-0000-0000-000000000001");
        var rootId = query.PublicationId ?? PublicationId;
        var entity = query.EntityPath ?? "orders";
        var seq = query.SequenceNumber ?? 42;
        var summary = new MessageTraceSummary(
            rootId,
            entity,
            seq,
            ManagementExamples.Now,
            ManagementExamples.Now,
            query.MessageId ?? "order-97",
            query.CorrelationId,
            "ParcelAccepted",
            query.TraceId,
            query.TraceId is not null ? "traceparent" : null,
            1,
            [entity],
            ["Published"]);
        var ev = new MessageTraceEvent(
            1, ManagementExamples.Now, "Published", entity, null, seq, null, null,
            rootId, null, rootId, summary.MessageId, summary.CorrelationId, summary.Subject,
            summary.TraceId, summary.TraceSource);
        return new MessageTraceResult(
            brokerId,
            MessageTraceResolution.Resolved,
            CaptureEnabled: true,
            LatestPosition: 10,
            MissingThrough: 0,
            Target: summary,
            BrokerObservedEvents: [ev],
            RelatedSends: [],
            AmbiguousMatches: [],
            Gaps: [],
            Notes:
            [
                new TraceNote(TraceNoteKind.MissingCorrelationId,
                    "The traced message has no CorrelationId; correlation-based linking is unavailable."),
                new TraceNote(TraceNoteKind.NoRelatedSends,
                    "No separate sends in retained history matched this message's correlation or trace metadata.")
            ]);
    }

    public DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query)
    {
        LastDeadLetterHistoryQuery = query;
        if (DeadLetterHistoryHandler is { } handler)
        {
            return handler(query);
        }

        var brokerId = Guid.Parse("20000000-0000-0000-0000-000000000001");
        string mainPath = query.EntityPath.EndsWith("/$deadletterqueue", StringComparison.OrdinalIgnoreCase)
            ? query.EntityPath[..^"/$deadletterqueue".Length]
            : query.EntityPath;
        string dlqPath = mainPath + "/$deadletterqueue";
        var instanceId = PublicationId;
        var delivered1 = new DeadLetterTimelineEvent(2, ManagementExamples.Now, "Delivered", mainPath, null, 1, 1, null, false);
        var abandoned1 = new DeadLetterTimelineEvent(3, ManagementExamples.Now.AddSeconds(1), "Abandoned", mainPath, null, 1, 1, null, false);
        var delivered2 = new DeadLetterTimelineEvent(4, ManagementExamples.Now.AddSeconds(2), "Delivered", mainPath, null, 1, 2, null, false);
        var lockExpired2 = new DeadLetterTimelineEvent(5, ManagementExamples.Now.AddSeconds(32), "LockExpired", mainPath, null, 1, 2, null, false);
        var deadLettered = new DeadLetterTimelineEvent(6, ManagementExamples.Now.AddSeconds(32), "DeadLettered", dlqPath, null, query.SequenceNumber, 2, null, true);

        return new DeadLetterDeliveryHistory(
            brokerId,
            DeadLetterHistoryStatus.Complete,
            CaptureEnabled: true,
            LatestPosition: 10,
            MissingThrough: 0,
            Sample: new DeadLetterSampleSummary(
                mainPath,
                dlqPath,
                query.SequenceNumber,
                OriginalSequenceNumber: 1,
                EnqueuedAtUtc: ManagementExamples.Now,
                DeadLetteredAtUtc: ManagementExamples.Now.AddSeconds(32),
                ExistsInDeadLetterQueue: true,
                DeadLetterDeliveryCount: 0,
                ObservedDeliveryAttempts: 2,
                DeadLetterReason: "MaxDeliveryCountExceeded",
                DeadLetterReasonOmitted: false,
                MessageId: "label-job-1",
                CorrelationId: null,
                Subject: "LabelPrintJob",
                InstanceId: instanceId,
                ParentInstanceId: null,
                RootInstanceId: instanceId,
                Origin: DeadLetterDeliveryOrigin.Original),
            Attempts:
            [
                new DeadLetterDeliveryAttempt(1, delivered1.TimestampUtc, abandoned1.TimestampUtc, "Abandoned",
                    false, 0, false, [delivered1, abandoned1]),
                new DeadLetterDeliveryAttempt(2, delivered2.TimestampUtc, lockExpired2.TimestampUtc, "LockExpired",
                    false, 0, true, [delivered2, lockExpired2, deadLettered])
            ],
            Timeline: [delivered1, abandoned1, delivered2, lockExpired2, deadLettered],
            RelatedDeliveries: [],
            Gaps: [],
            Notes: []);
    }

    public void SetCapture(bool enabled) => CaptureEnabled = enabled;

    public void SetBodyCapture(bool enabled) => BodyCaptureEnabled = enabled;

    public void ClearHistory() => ClearHistoryCalls++;

    public LocalMetricSnapshot GetMetrics(int windowMinutes = 1)
    {
        MetricsWindow = windowMinutes;
        if (MetricsGate is { } gate)
        {
            MetricsEntered.TrySetResult();
            gate.Wait(TimeSpan.FromSeconds(30));
            MetricsExited.TrySetResult();
        }

        var sample = new LocalMetricSample(ManagementExamples.Now,
            new MetricRates(1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
            new MetricGauges(Active: 1, MainDepth: 2));
        return new(windowMinutes, 1, [sample with
        {
            Entities = new Dictionary<EntityId, LocalMetricSample> { [ManagementExamples.Orders] = sample }
        }]);
    }

    public IReadOnlyList<ConfigurationTarget> ListDefinitions() => Definitions;

    public ConfigurationExport Export(ConfigurationTarget? target = null)
    {
        LastExportTarget = target;
        return new ConfigurationExport([1, 2, 3], ["warning"]);
    }

    public IReadOnlyList<string> Compare(ReadOnlyMemory<byte> file)
    {
        CompareCalls++;
        CompareBytes = file.Length;
        return ["changed"];
    }

    Task<EntitySnapshot> IEntityManager.GetAsync(EntityTarget target, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new EntitySnapshot(target, new EntitySettings(), false, "v1"));
    }

    public Task<EntitySnapshot> CreateAsync(CreateEntity request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        LastSettings = new DetailedSettings(request.Settings?.Status);
        return Task.FromResult(new EntitySnapshot(request.Target, request.Settings ?? new EntitySettings(), false, "v1"));
    }

    public Task<EntitySnapshot> UpdateAsync(UpdateEntity request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        LastSettings = new DetailedSettings(request.Settings.Status);
        return Task.FromResult(new EntitySnapshot(request.Target, request.Settings, false, "v2"));
    }

    public Task DeleteAsync(DeleteEntity request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    Task<RuleSet> IRuleManager.GetAsync(EntityTarget target, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new RuleSet(target, "v1", false, true, [], 2048, 16));
    }

    public Task<RuleSet> CreateAsync(SaveRule request, CancellationToken cancellationToken)
    {
        SaveRuleCalls++;
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new RuleSet(request.Target, "v1", false, false, [request.Rule], 2048, 16));
    }

    public Task<RuleSet> UpdateAsync(SaveRule request, CancellationToken cancellationToken)
    {
        SaveRuleCalls++;
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new RuleSet(request.Target, "v2", false, false, [request.Rule], 2048, 16));
    }

    public Task<RuleSet> DeleteAsync(DeleteRule request, CancellationToken cancellationToken)
    {
        DeleteRuleCalls++;
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new RuleSet(request.Target, "v3", false, true, [], 2048, 16));
    }

    public RuleTrial Simulate(RuleDefinition rule, IReadOnlyDictionary<string, JsonElement> sample)
    {
        LastTrial = new RuleTrial(true, new Dictionary<string, PropertyValue> { ["x"] = new("string", "y") });
        return LastTrial;
    }

    public IReceiveSession CreateSession()
    {
        var session = new LocalTestReceiveSession();
        lock (_gate)
        {
            _sessions.Add(session);
        }

        return session;
    }

    public IRemovalSession CreateRemovalSession()
    {
        var session = new LocalTestRemovalSession();
        lock (_gate)
        {
            _removalSessions.Add(session);
        }

        return session;
    }

    public FaultRuleSet GetRules()
    {
        lock (_gate)
        {
            return new FaultRuleSet([.. _faults], Enabled: true, Seed: 1);
        }
    }

    public FaultRuleSet AddRule(SaveFaultRule rule)
    {
        FaultRuleValidation.Validate(rule);
        lock (_gate)
        {
            string id = string.IsNullOrEmpty(rule.Id) ? Guid.NewGuid().ToString("N") : rule.Id;
            _faults.Add(new FaultRule(id, FaultRuleValidation.NormalizeEntityPath(rule.EntityPath),
                rule.Operation, rule.Type, rule.Probability, rule.MaxTriggers, rule.DelayMilliseconds,
                rule.ActiveFromUtc, rule.ActiveUntilUtc, 0));
            return new FaultRuleSet([.. _faults], Enabled: true, Seed: 1);
        }
    }

    public FaultRuleSet RemoveRule(string id)
    {
        lock (_gate)
        {
            if (_faults.RemoveAll(rule => string.Equals(rule.Id, id, StringComparison.OrdinalIgnoreCase)) == 0)
            {
                throw new ManagementException(ManagementError.NotFound, "The fault rule was not found.");
            }

            return new FaultRuleSet([.. _faults], Enabled: true, Seed: 1);
        }
    }

    public FaultRuleSet ClearRules()
    {
        lock (_gate)
        {
            _faults.Clear();
            return new FaultRuleSet([], Enabled: true, Seed: 1);
        }
    }

    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        SnapshotCalls.Add("list");
        lock (_gate)
        {
            IReadOnlyList<SnapshotInfo> result = [.. Snapshots.OrderBy(item => item.Name, StringComparer.Ordinal)];
            return Task.FromResult(result);
        }
    }

    public Task<SnapshotInfo> SaveSnapshotAsync(SnapshotRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        SnapshotCalls.Add($"save:{request.Name}");
        lock (_gate)
        {
            var info = new SnapshotInfo(request.Name, ManagementExamples.Now, 1, 1, 2, 3);
            Snapshots.RemoveAll(item => item.Name == request.Name);
            Snapshots.Add(info);
            LastSnapshot = info;
            return Task.FromResult(info);
        }
    }

    public Task RestoreSnapshotAsync(RestoreSnapshotRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        SnapshotCalls.Add($"restore:{request.Name}");
        lock (_gate)
        {
            if (!Snapshots.Any(item => item.Name == request.Name))
            {
                throw new ManagementException(ManagementError.NotFound, "Snapshot was not found.");
            }

            LastSnapshot = Snapshots.First(item => item.Name == request.Name);
            return Task.CompletedTask;
        }
    }

    public Task DeleteSnapshotAsync(DeleteSnapshotRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        SnapshotCalls.Add($"delete:{request.Name}");
        lock (_gate)
        {
            if (Snapshots.RemoveAll(item => item.Name == request.Name) == 0)
            {
                throw new ManagementException(ManagementError.NotFound, "Snapshot was not found.");
            }

            return Task.CompletedTask;
        }
    }

    public BrokerClockStatus GetClock()
    {
        lock (_gate)
        {
            return new BrokerClockStatus(BrokerClockMode.Manual, _manualNow);
        }
    }

    public BrokerClockStatus Advance(TimeSpan elapsed)
    {
        BrokerClockValidation.ValidateAdvance(elapsed);
        lock (_gate)
        {
            _manualNow = _manualNow.Add(elapsed);
            return new BrokerClockStatus(BrokerClockMode.Manual, _manualNow);
        }
    }
}

internal sealed class LocalTestReceiveSession : IReceiveSession
{
    private readonly Lock _gate = new();
    private readonly HashSet<Guid> _handles = [];
    private int _disposed;

    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;
    public int HandleCount
    {
        get
        {
            lock (_gate)
            {
                return _handles.Count;
            }
        }
    }

    public TaskCompletionSource CancellationObserved { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (request.WaitSeconds > 0)
        {
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                CancellationObserved.TrySetResult();
                throw;
            }
        }

        Guid? handle = null;
        if (request.Mode == DeliveryMode.PeekLock)
        {
            handle = Guid.NewGuid();
            lock (_gate)
            {
                _handles.Add(handle.Value);
            }
        }

        return new ReceiveResult([new Delivery(ManagementExamples.Example(request.Entity, 1), handle)]);
    }

    public Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        var items = new List<Delivery>();
        foreach (var sequence in request.SequenceNumbers)
        {
            Guid? handle = null;
            if (request.Mode == DeliveryMode.PeekLock)
            {
                handle = Guid.NewGuid();
                lock (_gate)
                {
                    _handles.Add(handle.Value);
                }
            }

            items.Add(new Delivery(ManagementExamples.Example(request.Entity, sequence, request.Subqueue), handle));
        }

        return Task.FromResult(new ReceiveResult(items));
    }

    public Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        var results = new List<SettlementResult>();
        foreach (var handle in request.Handles)
        {
            bool owned;
            lock (_gate)
            {
                if (request.Action == SettlementAction.Renew)
                {
                    owned = _handles.Contains(handle);
                }
                else
                {
                    owned = _handles.Remove(handle);
                }
            }

            results.Add(owned
                ? new SettlementResult(handle, SettlementOutcome.Succeeded,
                    request.Action == SettlementAction.Renew ? ManagementExamples.Now.AddMinutes(1) : null)
                : new SettlementResult(handle, SettlementOutcome.LockLost));
        }

        return Task.FromResult<IReadOnlyList<SettlementResult>>(results);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_gate)
        {
            _handles.Clear();
        }
    }
}

internal sealed class LocalTestRemovalSession : IRemovalSession
{
    private Guid? _pending;
    private bool _pendingRedrive;

    public int PreviewCalls { get; private set; }
    public int RedrivePreviewCalls { get; private set; }
    public int RedriveCalls { get; private set; }

    public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        PreviewCalls++;
        _pending = Guid.NewGuid();
        _pendingRedrive = false;
        return new RemovalReview(_pending.Value, ManagementExamples.Now.AddMinutes(2), [1, 2], [3], [4]);
    }

    public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_pending != confirmation.ReviewId || _pendingRedrive)
        {
            throw new ManagementException(ManagementError.StaleTarget, "Review the selection again.");
        }

        _pending = null;
        return new RemovalOutcome([1], [2], [3]);
    }

    public RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        RedrivePreviewCalls++;
        _pending = Guid.NewGuid();
        _pendingRedrive = true;
        return new RedriveReview(_pending.Value, ManagementExamples.Now.AddMinutes(2), ManagementExamples.Orders,
        [
            new RedriveItem(1, new Dictionary<string, int> { ["orders"] = 1 }),
            new RedriveItem(2, new Dictionary<string, int>(), "No matching subscription")
        ]);
    }

    public IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
        Action<RedriveResult>? progress = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_pending != confirmation.ReviewId || !_pendingRedrive)
        {
            throw new ManagementException(ManagementError.StaleTarget, "Review the selection again.");
        }

        _pending = null;
        RedriveCalls++;
        return
        [
            new RedriveResult(1, RedriveOutcome.Committed, 99),
            new RedriveResult(2, RedriveOutcome.Skipped)
        ];
    }
}
