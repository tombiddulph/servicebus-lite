using System.Text.Json;
using ServiceBusLite.Diagnostics;

namespace ServiceBusLite.Management.Local;

public sealed partial class LocalManagementClient : IMessageSender, IRedrive, IRoutingPreview,
    IActivityReader, IActivityCapture, IMetricReader, IConfigurationPreview, IEntityManager, IRuleManager,
    IManagementReceiver, IMessageRemoval, ISnapshotManager, IFaultManager, IBrokerClockManager
{
    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.GetBroker, null, LocalManagementJsonContext.Default.BrokerSummary, cancellationToken);

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.ListEntities,
            LocalPayload.Encode(query, LocalManagementJsonContext.Default.EntityQuery),
            LocalManagementJsonContext.Default.EntityPage, cancellationToken);

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.GetCounts,
            LocalPayload.Encode(entity, LocalManagementJsonContext.Default.EntityId),
            LocalManagementJsonContext.Default.MessageCounts, cancellationToken);

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.ListMessages,
            LocalPayload.Encode(query, LocalManagementJsonContext.Default.MessageQuery),
            LocalManagementJsonContext.Default.MessagePage, cancellationToken);

    public async Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
    {
        var response = await InvokeAsync(LocalOperation.GetMessage,
            LocalPayload.Encode(key, LocalManagementJsonContext.Default.MessageKey),
            LocalManagementJsonContext.Default.LocalMessageDetail, cancellationToken).ConfigureAwait(false);
        return response.Detail with { PublicationId = response.PublicationId };
    }

    public Task<MessageSearchPage> SearchMessagesAsync(MessageSearchQuery query, long fromSequence,
        CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.SearchMessages,
            LocalPayload.Encode(new LocalSearchRequest(query, fromSequence),
                LocalManagementJsonContext.Default.LocalSearchRequest),
            LocalManagementJsonContext.Default.MessageSearchPage, cancellationToken);

    public async Task<LocalManagementExport> ExportSelectedAsync(IReadOnlyList<MessageSummary> selected,
        CancellationToken cancellationToken = default)
    {
        var response = await InvokeAsync(LocalOperation.ExportMessages,
            LocalPayload.Encode(new LocalExportRequest(selected), LocalManagementJsonContext.Default.LocalExportRequest),
            LocalManagementJsonContext.Default.LocalExportResponse, cancellationToken).ConfigureAwait(false);
        return new LocalManagementExport(response.Json, response.Stale);
    }

    public LocalMetricSnapshot GetMetrics(int windowMinutes = 1) =>
        GetMetricsAsync(windowMinutes, CancellationToken.None).GetAwaiter().GetResult();

    public LocalMetricSnapshot GetMetrics(LocalMetricsQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);
        return GetMetricsAsync(query, CancellationToken.None).GetAwaiter().GetResult();
    }

    public Task<LocalMetricSnapshot> GetMetricsAsync(int windowMinutes, CancellationToken cancellationToken) =>
        GetMetricsAsync(new LocalMetricsQuery(windowMinutes), cancellationToken);

    public Task<LocalMetricSnapshot> GetMetricsAsync(LocalMetricsQuery query,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return InvokeAsync(LocalOperation.GetMetrics,
            LocalPayload.Encode(
                new LocalMetricsRequest(query.WindowMinutes, query.EntityScope, query.ScopeFiltered, query.SinceUtc),
                LocalManagementJsonContext.Default.LocalMetricsRequest),
            LocalManagementJsonContext.Default.LocalMetricSnapshot, cancellationToken);
    }

    public ActivityStatus GetActivityStatus() =>
        GetActivityStatusAsync(CancellationToken.None).GetAwaiter().GetResult();

    public Task<ActivityStatus> GetActivityStatusAsync(CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.GetActivityStatus, null, LocalManagementJsonContext.Default.ActivityStatus, cancellationToken);

    public ActivityPage ReadActivity(ActivityQuery query) =>
        ReadActivityAsync(query, CancellationToken.None).GetAwaiter().GetResult();

    public Task<ActivityPage> ReadActivityAsync(ActivityQuery query, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.ReadActivity,
            LocalPayload.Encode(query, LocalManagementJsonContext.Default.ActivityQuery),
            LocalManagementJsonContext.Default.ActivityPage, cancellationToken);

    public ConnectionActivity GetConnections() =>
        InvokeSync(LocalOperation.GetConnections, null, LocalManagementJsonContext.Default.ConnectionActivity)
            .GetAwaiter().GetResult();

    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position) =>
        InvokeSync(LocalOperation.ReadCapturedBody,
            LocalPayload.Encode(new LocalCapturedBodyRequest(brokerInstanceId, position),
                LocalManagementJsonContext.Default.LocalCapturedBodyRequest),
            LocalManagementJsonContext.Default.LocalCapturedBodyResponse).GetAwaiter().GetResult().Body;

    public void SetCapture(bool enabled)
    {
        EnsureCapability(LocalManagementCapabilities.ActivityCapture);
        var payload = LocalPayload.Encode(new LocalSetCaptureRequest(enabled),
            LocalManagementJsonContext.Default.LocalSetCaptureRequest);
        InvokeVoidAsync(LocalOperation.SetActivityCapture, payload, CancellationToken.None)
            .GetAwaiter().GetResult();
    }

    public void SetBodyCapture(bool enabled)
    {
        EnsureCapability(LocalManagementCapabilities.ActivityCapture);
        var payload = LocalPayload.Encode(new LocalSetBodyCaptureRequest(enabled),
            LocalManagementJsonContext.Default.LocalSetBodyCaptureRequest);
        InvokeVoidAsync(LocalOperation.SetBodyCapture, payload, CancellationToken.None)
            .GetAwaiter().GetResult();
    }

    public void ClearHistory()
    {
        EnsureCapability(LocalManagementCapabilities.ActivityCapture);
        InvokeVoidAsync(LocalOperation.ClearActivityHistory, null, CancellationToken.None)
            .GetAwaiter().GetResult();
    }

    public IReadOnlyList<ConfigurationTarget> ListDefinitions()
    {
        EnsureCapability(LocalManagementCapabilities.ConfigurationPreview);
        return InvokeSync(LocalOperation.ListConfigurationDefinitions, null,
            LocalManagementJsonContext.Default.LocalDefinitionsResponse).GetAwaiter().GetResult().Items;
    }

    public ConfigurationExport Export(ConfigurationTarget? target = null)
    {
        EnsureCapability(LocalManagementCapabilities.ConfigurationPreview);
        return InvokeSync(LocalOperation.ExportConfiguration,
            LocalPayload.Encode(new LocalConfigurationExportRequest(target),
                LocalManagementJsonContext.Default.LocalConfigurationExportRequest),
            LocalManagementJsonContext.Default.ConfigurationExport).GetAwaiter().GetResult();
    }

    public IReadOnlyList<string> Compare(ReadOnlyMemory<byte> file)
    {
        EnsureCapability(LocalManagementCapabilities.ConfigurationPreview);
        return InvokeSync(LocalOperation.CompareConfiguration,
            LocalPayload.Encode(new LocalCompareRequest(file.ToArray()),
                LocalManagementJsonContext.Default.LocalCompareRequest),
            LocalManagementJsonContext.Default.LocalCompareResponse).GetAwaiter().GetResult().Messages;
    }

    public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.SendMessage,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.SendRequest),
            LocalManagementJsonContext.Default.SendResult, cancellationToken);

    public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) =>
        InvokeVoidAsync(LocalOperation.CancelScheduled,
            LocalPayload.Encode(new LocalCancelScheduledRequest(key, Confirm: true),
                LocalManagementJsonContext.Default.LocalCancelScheduledRequest),
            cancellationToken);

    public Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.RedriveMessage,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.RedriveRequest),
            LocalManagementJsonContext.Default.SendResult, cancellationToken);

    public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.PreviewRouting,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.SendRequest),
            LocalManagementJsonContext.Default.RoutingPreview, cancellationToken).GetAwaiter().GetResult();

    public RoutingPreview Preview(SendRequest request, RoutingPreviewOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.IsDefaultFlat)
        {
            return Preview(request, cancellationToken);
        }

        return InvokeAsync(LocalOperation.PreviewRoutingRecursive,
            LocalPayload.Encode(new LocalRoutingPreviewRequest(request, options),
                LocalManagementJsonContext.Default.LocalRoutingPreviewRequest),
            LocalManagementJsonContext.Default.RoutingPreview, cancellationToken).GetAwaiter().GetResult();
    }

    Task<EntitySnapshot> IEntityManager.GetAsync(EntityTarget target, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.EntityGet,
            LocalPayload.Encode(target, LocalManagementJsonContext.Default.EntityTarget),
            LocalManagementJsonContext.Default.EntitySnapshot, cancellationToken);

    public Task<EntitySnapshot> CreateAsync(CreateEntity request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.EntityCreate,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.CreateEntity),
            LocalManagementJsonContext.Default.EntitySnapshot, cancellationToken);

    public Task<EntitySnapshot> UpdateAsync(UpdateEntity request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.EntityUpdate,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.UpdateEntity),
            LocalManagementJsonContext.Default.EntitySnapshot, cancellationToken);

    public Task DeleteAsync(DeleteEntity request, CancellationToken cancellationToken) =>
        InvokeVoidAsync(LocalOperation.EntityDelete,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.DeleteEntity),
            cancellationToken);

    Task<RuleSet> IRuleManager.GetAsync(EntityTarget target, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.RuleGet,
            LocalPayload.Encode(target, LocalManagementJsonContext.Default.EntityTarget),
            LocalManagementJsonContext.Default.RuleSet, cancellationToken);

    public Task<RuleSet> CreateAsync(SaveRule request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.RuleCreate,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.SaveRule),
            LocalManagementJsonContext.Default.RuleSet, cancellationToken);

    public Task<RuleSet> UpdateAsync(SaveRule request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.RuleUpdate,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.SaveRule),
            LocalManagementJsonContext.Default.RuleSet, cancellationToken);

    public Task<RuleSet> DeleteAsync(DeleteRule request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.RuleDelete,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.DeleteRule),
            LocalManagementJsonContext.Default.RuleSet, cancellationToken);

    public RuleTrial Simulate(RuleDefinition rule, IReadOnlyDictionary<string, JsonElement> sample)
    {
        EnsureCapability(LocalManagementCapabilities.RuleManager);
        return InvokeSync(LocalOperation.RuleSimulate,
            LocalPayload.Encode(new LocalSimulateRequest(rule, sample),
                LocalManagementJsonContext.Default.LocalSimulateRequest),
            LocalManagementJsonContext.Default.RuleTrial).GetAwaiter().GetResult();
    }

    public IReceiveSession CreateSession()
    {
        EnsureCapability(LocalManagementCapabilities.Receiver);
        return OpenReceiveSessionAsync(_options).GetAwaiter().GetResult();
    }

    /// <summary>Opens a dedicated connection owned by the returned session.</summary>
    public static async Task<IReceiveSession> OpenReceiveSessionAsync(LocalManagementClientOptions options,
        CancellationToken cancellationToken = default)
    {
        var sessionClient = await ConnectAsync(options, cancellationToken).ConfigureAwait(false);
        if ((sessionClient.Capabilities & LocalManagementCapabilities.Receiver) == 0)
        {
            sessionClient.Dispose();
            throw new NotSupportedException("The local management server does not support receiving.");
        }

        return new LocalReceiveSession(sessionClient);
    }

    public IRemovalSession CreateRemovalSession()
    {
        EnsureCapability(LocalManagementCapabilities.Removal);
        return new LocalRemovalSession(this);
    }

    public FaultRuleSet GetRules()
    {
        EnsureCapability(LocalManagementCapabilities.FaultInjection);
        return InvokeSync(LocalOperation.FaultRuleList, null,
            LocalManagementJsonContext.Default.FaultRuleSet).GetAwaiter().GetResult();
    }

    public FaultRuleSet AddRule(SaveFaultRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        FaultRuleValidation.Validate(rule);
        EnsureCapability(LocalManagementCapabilities.FaultInjection);
        return InvokeSync(LocalOperation.FaultRuleAdd,
            LocalPayload.Encode(rule, LocalManagementJsonContext.Default.SaveFaultRule),
            LocalManagementJsonContext.Default.FaultRuleSet).GetAwaiter().GetResult();
    }

    public FaultRuleSet RemoveRule(string id)
    {
        FaultRuleValidation.ValidateId(id);
        EnsureCapability(LocalManagementCapabilities.FaultInjection);
        return InvokeSync(LocalOperation.FaultRuleRemove,
            LocalPayload.Encode(new LocalRemoveFaultRuleRequest(id),
                LocalManagementJsonContext.Default.LocalRemoveFaultRuleRequest),
            LocalManagementJsonContext.Default.FaultRuleSet).GetAwaiter().GetResult();
    }

    public FaultRuleSet ClearRules()
    {
        EnsureCapability(LocalManagementCapabilities.FaultInjection);
        return InvokeSync(LocalOperation.FaultRuleClear, null,
            LocalManagementJsonContext.Default.FaultRuleSet).GetAwaiter().GetResult();
    }

    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.SnapshotList, null,
            LocalManagementJsonContext.Default.SnapshotList, cancellationToken);

    public Task<SnapshotInfo> SaveSnapshotAsync(SnapshotRequest request, CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.SnapshotSave,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.SnapshotRequest),
            LocalManagementJsonContext.Default.SnapshotInfo, cancellationToken);

    public Task RestoreSnapshotAsync(RestoreSnapshotRequest request, CancellationToken cancellationToken) =>
        InvokeVoidAsync(LocalOperation.SnapshotRestore,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.RestoreSnapshotRequest),
            cancellationToken);

    public Task DeleteSnapshotAsync(DeleteSnapshotRequest request, CancellationToken cancellationToken) =>
        InvokeVoidAsync(LocalOperation.SnapshotDelete,
            LocalPayload.Encode(request, LocalManagementJsonContext.Default.DeleteSnapshotRequest),
            cancellationToken);

    public BrokerClockStatus GetClock()
    {
        EnsureCapability(LocalManagementCapabilities.ManualClock);
        return InvokeSync(LocalOperation.GetBrokerClock, null,
            LocalManagementJsonContext.Default.BrokerClockStatus).GetAwaiter().GetResult();
    }

    public BrokerClockStatus Advance(TimeSpan elapsed)
    {
        BrokerClockValidation.ValidateAdvance(elapsed);
        EnsureCapability(LocalManagementCapabilities.ManualClock);
        return InvokeSync(LocalOperation.AdvanceBrokerClock,
            LocalPayload.Encode(new AdvanceBrokerClockRequest(elapsed),
                LocalManagementJsonContext.Default.AdvanceBrokerClockRequest),
            LocalManagementJsonContext.Default.BrokerClockStatus).GetAwaiter().GetResult();
    }

    public BrokerClockStatus AdvanceToDeadline(DateTimeOffset target)
    {
        EnsureCapability(LocalManagementCapabilities.ManualClock);
        return InvokeSync(
                LocalOperation.AdvanceBrokerClock,
                LocalPayload.Encode(
                    new AdvanceBrokerClockRequest(TimeSpan.Zero, target),
                    LocalManagementJsonContext.Default.AdvanceBrokerClockRequest
                ),
                LocalManagementJsonContext.Default.BrokerClockStatus
            )
            .GetAwaiter()
            .GetResult();
    }

    public MissingEntitiesSnapshot GetMissingEntities() =>
        GetMissingEntitiesAsync(CancellationToken.None).GetAwaiter().GetResult();

    public Task<MissingEntitiesSnapshot> GetMissingEntitiesAsync(CancellationToken cancellationToken) =>
        InvokeAsync(LocalOperation.GetMissingEntities, null,
            LocalManagementJsonContext.Default.MissingEntitiesSnapshot, cancellationToken);

    public MessageTraceResult TraceMessage(MessageTraceQuery query)
    {
        LocalValidation.Validate(query);
        EnsureCapability(LocalManagementCapabilities.Activity);
        return InvokeSync(LocalOperation.TraceMessage,
            LocalPayload.Encode(query, LocalManagementJsonContext.Default.MessageTraceQuery),
            LocalManagementJsonContext.Default.MessageTraceResult).GetAwaiter().GetResult();
    }

    public DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query)
    {
        LocalValidation.Validate(query);
        EnsureCapability(LocalManagementCapabilities.Activity);
        return InvokeSync(LocalOperation.GetDeadLetterDeliveryHistory,
            LocalPayload.Encode(query, LocalManagementJsonContext.Default.DeadLetterDeliveryQuery),
            LocalManagementJsonContext.Default.DeadLetterDeliveryHistory).GetAwaiter().GetResult();
    }

    public Task<WaitingEntitiesPage> ListWaitingEntitiesAsync(WaitingEntitiesQuery? query = null,
        CancellationToken cancellationToken = default) =>
        InvokeAsync(LocalOperation.ListWaitingEntities,
            LocalPayload.Encode(query ?? new WaitingEntitiesQuery(),
                LocalManagementJsonContext.Default.WaitingEntitiesQuery),
            LocalManagementJsonContext.Default.WaitingEntitiesPage, cancellationToken);
}
