using System.Text.Json;
using System.Text.Json.Serialization;
using ServiceBusLite.Diagnostics;

namespace ServiceBusLite.Management.Local;

internal enum LocalOperation
{
    GetBroker,
    ListEntities,
    GetCounts,
    ListMessages,
    GetMessage,
    SearchMessages,
    ExportMessages,
    GetMetrics,
    GetActivityStatus,
    ReadActivity,
    GetConnections,
    ReadCapturedBody,
    SetActivityCapture,
    ClearActivityHistory,
    SetBodyCapture,
    ListConfigurationDefinitions,
    ExportConfiguration,
    CompareConfiguration,
    SendMessage,
    CancelScheduled,
    RedriveMessage,
    PreviewRouting,
    EntityGet,
    EntityCreate,
    EntityUpdate,
    EntityDelete,
    RuleGet,
    RuleCreate,
    RuleUpdate,
    RuleDelete,
    RuleSimulate,
    Receive,
    ReceiveDeferred,
    Settle,
    PreviewRemoval,
    RemoveMessages,
    PreviewRedrive,
    RedriveBatch,
    SnapshotList,
    SnapshotSave,
    SnapshotRestore,
    SnapshotDelete,
    FaultRuleList,
    FaultRuleAdd,
    FaultRuleRemove,
    FaultRuleClear,
    PreviewRoutingRecursive,
    GetBrokerClock,
    AdvanceBrokerClock,
    GetMissingEntities,
    TraceMessage,
    ListWaitingEntities,
    GetDeadLetterDeliveryHistory
}

internal sealed record LocalSearchRequest(MessageSearchQuery Query,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long FromSequence = 0);

internal sealed record LocalExportRequest(IReadOnlyList<MessageSummary> Selected);

internal sealed record LocalExportResponse(byte[] Json,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    IReadOnlyList<long> Stale);

internal sealed record LocalMetricsRequest(
    int WindowMinutes,
    EntityId? EntityScope = null,
    bool ScopeFiltered = false,
    DateTimeOffset? SinceUtc = null);

internal sealed record LocalCapturedBodyRequest(Guid BrokerInstanceId,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long Position);

internal sealed record LocalCapturedBodyResponse(byte[]? Body);

internal sealed record LocalSetCaptureRequest(bool Enabled);

internal sealed record LocalSetBodyCaptureRequest(bool Enabled);

internal sealed record LocalConfigurationExportRequest(ConfigurationTarget? Target);

internal sealed record LocalDefinitionsResponse(IReadOnlyList<ConfigurationTarget> Items);

internal sealed record LocalCompareRequest(byte[] File);

internal sealed record LocalCompareResponse(IReadOnlyList<string> Messages);

internal sealed record LocalCancelScheduledRequest(MessageKey Key, bool Confirm);

internal sealed record LocalRoutingPreviewRequest(SendRequest Request, RoutingPreviewOptions Options);

internal sealed record LocalSimulateRequest(RuleDefinition Rule, IReadOnlyDictionary<string, JsonElement> Sample);

internal sealed record LocalSettlementResults(IReadOnlyList<SettlementResult> Items);

internal sealed record LocalRemoveFaultRuleRequest(string Id);

internal sealed record LocalRemovalReview(Guid ReviewId, DateTimeOffset ExpiresAt, IReadOnlyList<long> Eligible,
    IReadOnlyList<long> Skipped, IReadOnlyList<long> Stale)
{
    public static LocalRemovalReview From(RemovalReview value) =>
        new(value.ReviewId, value.ExpiresAt, value.Eligible, value.Skipped, value.Stale);

    public RemovalReview ToContract() => new(ReviewId, ExpiresAt, Eligible, Skipped, Stale);
}

internal sealed record LocalRemovalOutcome(IReadOnlyList<long> Removed, IReadOnlyList<long> Skipped,
    IReadOnlyList<long> Stale)
{
    public static LocalRemovalOutcome From(RemovalOutcome value) =>
        new(value.Removed, value.Skipped, value.Stale);

    public RemovalOutcome ToContract() => new(Removed, Skipped, Stale);
}

internal sealed record LocalRedriveItem(long SequenceNumber, IReadOnlyDictionary<string, int> Copies,
    string? Exclusion = null)
{
    public static LocalRedriveItem From(RedriveItem value) =>
        new(value.SequenceNumber, value.Copies, value.Exclusion);

    public RedriveItem ToContract() => new(SequenceNumber, Copies, Exclusion);
}

internal sealed record LocalRedriveReview(Guid ReviewId, DateTimeOffset ExpiresAt, EntityId Destination,
    IReadOnlyList<LocalRedriveItem> Items)
{
    public static LocalRedriveReview From(RedriveReview value) =>
        new(value.ReviewId, value.ExpiresAt, value.Destination, [.. value.Items.Select(LocalRedriveItem.From)]);

    public RedriveReview ToContract() => new(ReviewId, ExpiresAt, Destination, [.. Items.Select(item => item.ToContract())]);
}

internal sealed record LocalRedriveResult(long SequenceNumber, RedriveOutcome Outcome, long? NewSequenceNumber = null)
{
    public static LocalRedriveResult From(RedriveResult value) =>
        new(value.SequenceNumber, value.Outcome, value.NewSequenceNumber);

    public RedriveResult ToContract() => new(SequenceNumber, Outcome, NewSequenceNumber);
}

internal sealed record LocalRedriveResults(IReadOnlyList<LocalRedriveResult> Items);

internal static class LocalProtocol
{
    public const LocalManagementCapabilities OwnerCapabilities =
        LocalManagementCapabilities.Receiver | LocalManagementCapabilities.Removal;

    public static LocalManagementCapabilities RequiredCapability(LocalOperation operation) => operation switch
    {
        LocalOperation.GetBroker or LocalOperation.ListEntities or LocalOperation.GetCounts or
            LocalOperation.ListMessages or LocalOperation.GetMessage or LocalOperation.SearchMessages or
            LocalOperation.ExportMessages or LocalOperation.ListWaitingEntities => LocalManagementCapabilities.Reader,
        LocalOperation.GetMetrics => LocalManagementCapabilities.Metrics,
        LocalOperation.GetActivityStatus or LocalOperation.ReadActivity or LocalOperation.GetConnections or
            LocalOperation.ReadCapturedBody or LocalOperation.GetMissingEntities or
            LocalOperation.TraceMessage or LocalOperation.GetDeadLetterDeliveryHistory => LocalManagementCapabilities.Activity,
        LocalOperation.SetActivityCapture or LocalOperation.ClearActivityHistory or
            LocalOperation.SetBodyCapture => LocalManagementCapabilities.ActivityCapture,
        LocalOperation.ListConfigurationDefinitions or LocalOperation.ExportConfiguration or
            LocalOperation.CompareConfiguration => LocalManagementCapabilities.ConfigurationPreview,
        LocalOperation.SendMessage or LocalOperation.CancelScheduled => LocalManagementCapabilities.Sender,
        LocalOperation.RedriveMessage => LocalManagementCapabilities.Redrive,
        LocalOperation.PreviewRouting or LocalOperation.PreviewRoutingRecursive =>
            LocalManagementCapabilities.RoutingPreview,
        LocalOperation.EntityGet or LocalOperation.EntityCreate or LocalOperation.EntityUpdate or
            LocalOperation.EntityDelete => LocalManagementCapabilities.EntityManager,
        LocalOperation.RuleGet or LocalOperation.RuleCreate or LocalOperation.RuleUpdate or
            LocalOperation.RuleDelete or LocalOperation.RuleSimulate => LocalManagementCapabilities.RuleManager,
        LocalOperation.Receive or LocalOperation.ReceiveDeferred or
            LocalOperation.Settle => LocalManagementCapabilities.Receiver,
        LocalOperation.PreviewRemoval or LocalOperation.RemoveMessages or
            LocalOperation.PreviewRedrive or LocalOperation.RedriveBatch => LocalManagementCapabilities.Removal,
        LocalOperation.SnapshotList or LocalOperation.SnapshotSave or
            LocalOperation.SnapshotRestore or LocalOperation.SnapshotDelete => LocalManagementCapabilities.Snapshots,
        LocalOperation.FaultRuleList or LocalOperation.FaultRuleAdd or
            LocalOperation.FaultRuleRemove or LocalOperation.FaultRuleClear =>
            LocalManagementCapabilities.FaultInjection,
        LocalOperation.GetBrokerClock or LocalOperation.AdvanceBrokerClock =>
            LocalManagementCapabilities.ManualClock,
        _ => LocalManagementCapabilities.None
    };

    public static bool IsMutating(LocalOperation operation) => operation switch
    {
        LocalOperation.SetActivityCapture or LocalOperation.ClearActivityHistory or
            LocalOperation.SetBodyCapture or LocalOperation.SendMessage or LocalOperation.CancelScheduled or
            LocalOperation.RedriveMessage or LocalOperation.EntityCreate or LocalOperation.EntityUpdate or
            LocalOperation.EntityDelete or LocalOperation.RuleCreate or LocalOperation.RuleUpdate or
            LocalOperation.RuleDelete or LocalOperation.Receive or LocalOperation.ReceiveDeferred or
            LocalOperation.Settle or LocalOperation.PreviewRemoval or LocalOperation.RemoveMessages or
            LocalOperation.PreviewRedrive or LocalOperation.RedriveBatch or
            LocalOperation.SnapshotSave or LocalOperation.SnapshotRestore or LocalOperation.SnapshotDelete or
            LocalOperation.FaultRuleAdd or LocalOperation.FaultRuleRemove or
            LocalOperation.FaultRuleClear or LocalOperation.AdvanceBrokerClock => true,
        _ => false
    };
}
