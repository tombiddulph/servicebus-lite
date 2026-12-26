using System.Text.Json;
using System.Text.Json.Serialization;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer.Host;

internal sealed record ErrorResponse([property: JsonPropertyName("code")] string Code);

internal sealed record AntiforgeryResponse([property: JsonPropertyName("requestToken")] string? RequestToken);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web, UseStringEnumConverter = true)]
[JsonSerializable(typeof(BrokerSummary))]
[JsonSerializable(typeof(EntitySnapshot))]
[JsonSerializable(typeof(RuleSet))]
[JsonSerializable(typeof(EntityPage))]
[JsonSerializable(typeof(MessageCounts))]
[JsonSerializable(typeof(MessagePage))]
[JsonSerializable(typeof(MessageDetail))]
[JsonSerializable(typeof(FaultRuleSet))]
[JsonSerializable(typeof(AntiforgeryResponse))]
[JsonSerializable(typeof(ErrorResponse))]
[JsonSerializable(typeof(SnapshotInfo))]
[JsonSerializable(typeof(IReadOnlyList<SnapshotInfo>), TypeInfoPropertyName = "SnapshotList")]
[JsonSerializable(typeof(BrokerClockStatus))]
[JsonSerializable(typeof(MissingEntitiesSnapshot))]
[JsonSerializable(typeof(MessageTraceResult))]
[JsonSerializable(typeof(DeadLetterDeliveryHistory))]
[JsonSerializable(typeof(WaitingEntityItem))]
[JsonSerializable(typeof(WaitingEntitiesPage))]
internal sealed partial class ManagementApiJsonContext : JsonSerializerContext;

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    AllowDuplicateProperties = false,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    UseStringEnumConverter = true)]
[JsonSerializable(typeof(ManagementCommands.CancelRequest), TypeInfoPropertyName = "CancelRequest")]
[JsonSerializable(typeof(ManagementCommands.SearchRequest), TypeInfoPropertyName = "SearchRequest")]
[JsonSerializable(typeof(ManagementCommands.ClearFaultsRequest), TypeInfoPropertyName = "ClearFaultsRequest")]
[JsonSerializable(typeof(ManagementCommands.PreviewRoutingRequest), TypeInfoPropertyName = "PreviewRoutingRequest")]
[JsonSerializable(typeof(SaveFaultRule))]
[JsonSerializable(typeof(FaultRuleSet))]
[JsonSerializable(typeof(SendRequest))]
[JsonSerializable(typeof(RedriveRequest))]
[JsonSerializable(typeof(ReceiveRequest))]
[JsonSerializable(typeof(DeferredRequest))]
[JsonSerializable(typeof(SettlementRequest))]
[JsonSerializable(typeof(RemovalSelection))]
[JsonSerializable(typeof(ConfirmRemoval))]
[JsonSerializable(typeof(CreateEntity))]
[JsonSerializable(typeof(UpdateEntity))]
[JsonSerializable(typeof(DeleteEntity))]
[JsonSerializable(typeof(SaveRule))]
[JsonSerializable(typeof(DeleteRule))]
[JsonSerializable(typeof(MessageSearchPage))]
[JsonSerializable(typeof(RoutingPreview))]
[JsonSerializable(typeof(SendResult))]
[JsonSerializable(typeof(ReceiveResult))]
[JsonSerializable(typeof(IReadOnlyList<SettlementResult>), TypeInfoPropertyName = "SettlementResults")]
[JsonSerializable(typeof(RedriveReview))]
[JsonSerializable(typeof(IReadOnlyList<RedriveResult>), TypeInfoPropertyName = "RedriveResults")]
[JsonSerializable(typeof(RemovalReview))]
[JsonSerializable(typeof(RemovalOutcome))]
[JsonSerializable(typeof(EntitySnapshot))]
[JsonSerializable(typeof(RuleSet))]
[JsonSerializable(typeof(ErrorResponse))]
[JsonSerializable(typeof(SnapshotInfo))]
[JsonSerializable(typeof(SnapshotRequest))]
[JsonSerializable(typeof(RestoreSnapshotRequest))]
[JsonSerializable(typeof(DeleteSnapshotRequest))]
[JsonSerializable(typeof(IReadOnlyList<SnapshotInfo>), TypeInfoPropertyName = "SnapshotList")]
[JsonSerializable(typeof(AdvanceBrokerClockRequest))]
[JsonSerializable(typeof(BrokerClockStatus))]
internal sealed partial class ManagementCommandJsonContext : JsonSerializerContext;
