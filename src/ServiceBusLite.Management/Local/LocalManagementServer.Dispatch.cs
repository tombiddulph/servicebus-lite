using System.Text.Json;

namespace ServiceBusLite.Management.Local;

public sealed partial class LocalManagementServer
{
    private Task<JsonElement?> DispatchAsync(LocalOperation operation, JsonElement? payload, OwnerLease? owner,
        CancellationToken cancellationToken) => operation switch
    {
        LocalOperation.GetBroker => GetBrokerAsync(cancellationToken),
        LocalOperation.ListEntities => ListEntitiesAsync(payload, cancellationToken),
        LocalOperation.GetCounts => GetCountsAsync(payload, cancellationToken),
        LocalOperation.ListMessages => ListMessagesAsync(payload, cancellationToken),
        LocalOperation.GetMessage => GetMessageAsync(payload, cancellationToken),
        LocalOperation.SearchMessages => SearchMessagesAsync(payload, cancellationToken),
        LocalOperation.ExportMessages => ExportMessagesAsync(payload, cancellationToken),
        LocalOperation.GetMetrics => Task.FromResult(GetMetrics(payload)),
        LocalOperation.GetActivityStatus => Task.FromResult(GetActivityStatus()),
        LocalOperation.ReadActivity => Task.FromResult(ReadActivity(payload)),
        LocalOperation.GetConnections => Task.FromResult(GetConnections()),
        LocalOperation.ReadCapturedBody => Task.FromResult(ReadCapturedBody(payload)),
        LocalOperation.SetActivityCapture => Task.FromResult(SetActivityCapture(payload)),
        LocalOperation.ClearActivityHistory => Task.FromResult(ClearActivityHistory()),
        LocalOperation.SetBodyCapture => Task.FromResult(SetBodyCapture(payload)),
        LocalOperation.ListConfigurationDefinitions => Task.FromResult(ListConfigurationDefinitions()),
        LocalOperation.ExportConfiguration => Task.FromResult(ExportConfiguration(payload)),
        LocalOperation.CompareConfiguration => Task.FromResult(CompareConfiguration(payload)),
        LocalOperation.SendMessage => SendMessageAsync(payload, cancellationToken),
        LocalOperation.CancelScheduled => CancelScheduledAsync(payload, cancellationToken),
        LocalOperation.RedriveMessage => RedriveMessageAsync(payload, cancellationToken),
        LocalOperation.PreviewRouting => PreviewRouting(payload, cancellationToken),
        LocalOperation.PreviewRoutingRecursive => PreviewRoutingRecursive(payload, cancellationToken),
        LocalOperation.EntityGet => EntityGetAsync(payload, cancellationToken),
        LocalOperation.EntityCreate => EntityCreateAsync(payload, cancellationToken),
        LocalOperation.EntityUpdate => EntityUpdateAsync(payload, cancellationToken),
        LocalOperation.EntityDelete => EntityDeleteAsync(payload, cancellationToken),
        LocalOperation.RuleGet => RuleGetAsync(payload, cancellationToken),
        LocalOperation.RuleCreate => RuleSaveAsync(payload, create: true, cancellationToken),
        LocalOperation.RuleUpdate => RuleSaveAsync(payload, create: false, cancellationToken),
        LocalOperation.RuleDelete => RuleDeleteAsync(payload, cancellationToken),
        LocalOperation.RuleSimulate => Task.FromResult(RuleSimulate(payload)),
        LocalOperation.Receive => ReceiveAsync(payload, owner, cancellationToken),
        LocalOperation.ReceiveDeferred => ReceiveDeferredAsync(payload, owner, cancellationToken),
        LocalOperation.Settle => SettleAsync(payload, owner, cancellationToken),
        LocalOperation.PreviewRemoval => Task.FromResult(PreviewRemoval(payload, owner, cancellationToken)),
        LocalOperation.RemoveMessages => Task.FromResult(RemoveMessages(payload, owner, cancellationToken)),
        LocalOperation.PreviewRedrive => Task.FromResult(PreviewRedrive(payload, owner, cancellationToken)),
        LocalOperation.RedriveBatch => Task.FromResult(RedriveBatch(payload, owner, cancellationToken)),
        LocalOperation.FaultRuleList => Task.FromResult(FaultRuleList()),
        LocalOperation.FaultRuleAdd => Task.FromResult(FaultRuleAdd(payload)),
        LocalOperation.FaultRuleRemove => Task.FromResult(FaultRuleRemove(payload)),
        LocalOperation.FaultRuleClear => Task.FromResult(FaultRuleClear()),

        LocalOperation.SnapshotList => ListSnapshotsAsync(cancellationToken),
        LocalOperation.SnapshotSave => SaveSnapshotAsync(payload, cancellationToken),
        LocalOperation.SnapshotRestore => RestoreSnapshotAsync(payload, cancellationToken),
        LocalOperation.SnapshotDelete => DeleteSnapshotAsync(payload, cancellationToken),
        LocalOperation.GetBrokerClock => Task.FromResult(GetBrokerClock()),
        LocalOperation.AdvanceBrokerClock => Task.FromResult(AdvanceBrokerClock(payload)),
        LocalOperation.GetMissingEntities => Task.FromResult(GetMissingEntities()),
        LocalOperation.TraceMessage => Task.FromResult(TraceMessage(payload)),
        LocalOperation.GetDeadLetterDeliveryHistory => Task.FromResult(GetDeadLetterDeliveryHistory(payload)),
        LocalOperation.ListWaitingEntities => ListWaitingEntitiesAsync(payload, cancellationToken),
        _ => throw new ManagementException(ManagementError.InvalidRequest, "The request operation is invalid.")
    };

    private JsonElement? FaultRuleList() =>
        LocalPayload.Encode(_faultManager!.GetRules(), LocalManagementJsonContext.Default.FaultRuleSet);

    private JsonElement? FaultRuleAdd(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.SaveFaultRule);
        try
        {
            FaultRuleValidation.Validate(request);
        }
        catch (ArgumentException)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "The fault rule is invalid.");
        }

        return LocalPayload.Encode(_faultManager!.AddRule(request), LocalManagementJsonContext.Default.FaultRuleSet);
    }

    private JsonElement? FaultRuleRemove(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalRemoveFaultRuleRequest);
        FaultRuleValidation.ValidateId(request.Id);
        return LocalPayload.Encode(_faultManager!.RemoveRule(request.Id), LocalManagementJsonContext.Default.FaultRuleSet);
    }

    private JsonElement? FaultRuleClear() =>
        LocalPayload.Encode(_faultManager!.ClearRules(), LocalManagementJsonContext.Default.FaultRuleSet);

    private async Task<JsonElement?> GetBrokerAsync(CancellationToken cancellationToken) =>
        LocalPayload.Encode(await _reader.GetBrokerAsync(cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.BrokerSummary);

    private async Task<JsonElement?> ListEntitiesAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var query = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.EntityQuery);
        LocalValidation.Validate(query);
        return LocalPayload.Encode(await _reader.ListEntitiesAsync(query, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.EntityPage);
    }

    private async Task<JsonElement?> GetCountsAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var entity = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.EntityId);
        LocalValidation.Validate(entity);
        return LocalPayload.Encode(await _reader.GetCountsAsync(entity, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.MessageCounts);
    }

    private async Task<JsonElement?> ListMessagesAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var query = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.MessageQuery);
        LocalValidation.Validate(query);
        return LocalPayload.Encode(await _reader.ListMessagesAsync(query, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.MessagePage);
    }

    private async Task<JsonElement?> GetMessageAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var key = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.MessageKey);
        LocalValidation.Validate(key);
        var detail = await _reader.GetMessageAsync(key, cancellationToken).ConfigureAwait(false);
        return LocalPayload.Encode(new LocalMessageDetail(detail, detail.PublicationId),
            LocalManagementJsonContext.Default.LocalMessageDetail);
    }

    private async Task<JsonElement?> SearchMessagesAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalSearchRequest);
        LocalValidation.Validate(request.Query, request.FromSequence);
        var page = await _reader.SearchMessagesAsync(request.Query, request.FromSequence, cancellationToken)
            .ConfigureAwait(false);
        return LocalPayload.Encode(page, LocalManagementJsonContext.Default.MessageSearchPage);
    }

    private async Task<JsonElement?> ExportMessagesAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalExportRequest);
        LocalValidation.Validate(request);
        using var memory = new MemoryStream();
        var stale = await _reader.ExportSelectedAsync(request.Selected, memory, cancellationToken).ConfigureAwait(false);
        if (memory.Length > MessageExport.MaxBytes)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Export exceeds 8 MiB.");
        }

        return LocalPayload.Encode(new LocalExportResponse(memory.ToArray(), stale),
            LocalManagementJsonContext.Default.LocalExportResponse);
    }

    private JsonElement? GetMetrics(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalMetricsRequest);
        LocalValidation.Validate(request);
        var snapshot = request.ScopeFiltered || request.SinceUtc is not null
            ? _metricReader!.GetMetrics(new Diagnostics.LocalMetricsQuery(
                request.WindowMinutes, request.EntityScope, request.ScopeFiltered, request.SinceUtc))
            : _metricReader!.GetMetrics(request.WindowMinutes);
        return LocalPayload.Encode(snapshot, LocalManagementJsonContext.Default.LocalMetricSnapshot);
    }

    private JsonElement? GetActivityStatus() =>
        LocalPayload.Encode(_activityReader!.GetActivityStatus(), LocalManagementJsonContext.Default.ActivityStatus);

    private JsonElement? ReadActivity(JsonElement? payload)
    {
        var query = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.ActivityQuery);
        LocalValidation.Validate(query);
        return LocalPayload.Encode(_activityReader!.ReadActivity(query), LocalManagementJsonContext.Default.ActivityPage);
    }

    private JsonElement? GetConnections() =>
        LocalPayload.Encode(_activityReader!.GetConnections(), LocalManagementJsonContext.Default.ConnectionActivity);

    private JsonElement? ReadCapturedBody(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalCapturedBodyRequest);
        LocalValidation.Validate(request);
        var body = _activityReader!.ReadCapturedBody(request.BrokerInstanceId, request.Position);
        if (body is { Length: > LocalValidation.MaxCapturedBodyBytes })
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Captured body exceeds the channel bound.");
        }

        return LocalPayload.Encode(new LocalCapturedBodyResponse(body),
            LocalManagementJsonContext.Default.LocalCapturedBodyResponse);
    }

    private JsonElement? SetActivityCapture(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalSetCaptureRequest);
        _activityCapture!.SetCapture(request.Enabled);
        return null;
    }

    private JsonElement? ClearActivityHistory()
    {
        _activityCapture!.ClearHistory();
        return null;
    }

    private JsonElement? SetBodyCapture(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalSetBodyCaptureRequest);
        _activityCapture!.SetBodyCapture(request.Enabled);
        return null;
    }

    private JsonElement? ListConfigurationDefinitions() =>
        LocalPayload.Encode(new LocalDefinitionsResponse(_configurationPreview!.ListDefinitions()),
            LocalManagementJsonContext.Default.LocalDefinitionsResponse);

    private JsonElement? ExportConfiguration(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalConfigurationExportRequest);
        return LocalPayload.Encode(_configurationPreview!.Export(request.Target),
            LocalManagementJsonContext.Default.ConfigurationExport);
    }

    private JsonElement? CompareConfiguration(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalCompareRequest);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(new LocalCompareResponse(_configurationPreview!.Compare(request.File)),
            LocalManagementJsonContext.Default.LocalCompareResponse);
    }

    private async Task<JsonElement?> SendMessageAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.SendRequest);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(await _sender!.SendAsync(request, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.SendResult);
    }

    private async Task<JsonElement?> CancelScheduledAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalCancelScheduledRequest);
        LocalValidation.Validate(request);
        await _sender!.CancelAsync(request.Key, cancellationToken).ConfigureAwait(false);
        return null;
    }

    private async Task<JsonElement?> RedriveMessageAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.RedriveRequest);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(await _redrive!.RedriveAsync(request, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.SendResult);
    }

    private Task<JsonElement?> PreviewRouting(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.SendRequest);
        LocalValidation.Validate(request);
        return Task.FromResult<JsonElement?>(LocalPayload.Encode(
            _routingPreview!.Preview(request, cancellationToken), LocalManagementJsonContext.Default.RoutingPreview));
    }

    private Task<JsonElement?> PreviewRoutingRecursive(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload,
            LocalManagementJsonContext.Default.LocalRoutingPreviewRequest);
        LocalValidation.Validate(request);
        return Task.FromResult<JsonElement?>(LocalPayload.Encode(
            _routingPreview!.Preview(request.Request, request.Options, cancellationToken),
            LocalManagementJsonContext.Default.RoutingPreview));
    }

    private async Task<JsonElement?> EntityGetAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var target = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.EntityTarget);
        LocalValidation.Validate(target);
        return LocalPayload.Encode(await _entityManager!.GetAsync(target, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.EntitySnapshot);
    }

    private async Task<JsonElement?> EntityCreateAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.CreateEntity);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(await _entityManager!.CreateAsync(request, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.EntitySnapshot);
    }

    private async Task<JsonElement?> EntityUpdateAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.UpdateEntity);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(await _entityManager!.UpdateAsync(request, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.EntitySnapshot);
    }

    private async Task<JsonElement?> EntityDeleteAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.DeleteEntity);
        LocalValidation.Validate(request);
        await _entityManager!.DeleteAsync(request, cancellationToken).ConfigureAwait(false);
        return null;
    }

    private async Task<JsonElement?> RuleGetAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var target = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.EntityTarget);
        LocalValidation.Validate(target);
        return LocalPayload.Encode(await _ruleManager!.GetAsync(target, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.RuleSet);
    }

    private async Task<JsonElement?> RuleSaveAsync(JsonElement? payload, bool create, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.SaveRule);
        LocalValidation.Validate(request);
        var result = create
            ? await _ruleManager!.CreateAsync(request, cancellationToken).ConfigureAwait(false)
            : await _ruleManager!.UpdateAsync(request, cancellationToken).ConfigureAwait(false);
        return LocalPayload.Encode(result, LocalManagementJsonContext.Default.RuleSet);
    }

    private async Task<JsonElement?> RuleDeleteAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.DeleteRule);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(await _ruleManager!.DeleteAsync(request, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.RuleSet);
    }

    private JsonElement? RuleSimulate(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.LocalSimulateRequest);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(_ruleManager!.Simulate(request.Rule, request.Sample),
            LocalManagementJsonContext.Default.RuleTrial);
    }

    private static async Task<JsonElement?> ReceiveAsync(JsonElement? payload, OwnerLease? owner,
        CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.ReceiveRequest);
        LocalValidation.Validate(request);
        var result = await RequireOwner(owner).GetReceive().ReceiveAsync(request, cancellationToken).ConfigureAwait(false);
        return LocalPayload.Encode(result, LocalManagementJsonContext.Default.ReceiveResult);
    }

    private static async Task<JsonElement?> ReceiveDeferredAsync(JsonElement? payload, OwnerLease? owner,
        CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.DeferredRequest);
        LocalValidation.Validate(request);
        var result = await RequireOwner(owner).GetReceive().ReceiveDeferredAsync(request, cancellationToken)
            .ConfigureAwait(false);
        return LocalPayload.Encode(result, LocalManagementJsonContext.Default.ReceiveResult);
    }

    private static async Task<JsonElement?> SettleAsync(JsonElement? payload, OwnerLease? owner,
        CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.SettlementRequest);
        LocalValidation.Validate(request);
        var results = await RequireOwner(owner).GetReceive().SettleAsync(request, cancellationToken)
            .ConfigureAwait(false);
        return LocalPayload.Encode(new LocalSettlementResults(results),
            LocalManagementJsonContext.Default.LocalSettlementResults);
    }

    private static JsonElement? PreviewRemoval(JsonElement? payload, OwnerLease? owner, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.RemovalSelection);
        LocalValidation.Validate(request);
        var review = RequireOwner(owner).GetRemoval().Preview(request, cancellationToken);
        return LocalPayload.Encode(LocalRemovalReview.From(review),
            LocalManagementJsonContext.Default.LocalRemovalReview);
    }

    private static JsonElement? RemoveMessages(JsonElement? payload, OwnerLease? owner, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.ConfirmRemoval);
        LocalValidation.Validate(request);
        var outcome = RequireOwner(owner).GetRemoval().Remove(request, cancellationToken);
        return LocalPayload.Encode(LocalRemovalOutcome.From(outcome),
            LocalManagementJsonContext.Default.LocalRemovalOutcome);
    }

    private static JsonElement? PreviewRedrive(JsonElement? payload, OwnerLease? owner, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.RemovalSelection);
        LocalValidation.Validate(request);
        var review = RequireOwner(owner).GetRemoval().PreviewRedrive(request, cancellationToken);
        return LocalPayload.Encode(LocalRedriveReview.From(review),
            LocalManagementJsonContext.Default.LocalRedriveReview);
    }

    private static JsonElement? RedriveBatch(JsonElement? payload, OwnerLease? owner, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.ConfirmRemoval);
        LocalValidation.Validate(request);
        var results = RequireOwner(owner).GetRemoval().Redrive(request, cancellationToken);
        return LocalPayload.Encode(new LocalRedriveResults([.. results.Select(LocalRedriveResult.From)]),
            LocalManagementJsonContext.Default.LocalRedriveResults);
    }

    private static OwnerLease RequireOwner(OwnerLease? owner) =>
        owner ?? throw new ManagementException(ManagementError.InvalidRequest, "The owner session is not available.");

    private async Task<JsonElement?> ListSnapshotsAsync(CancellationToken cancellationToken) =>
        LocalPayload.Encode(await _snapshots!.ListSnapshotsAsync(cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.SnapshotList);

    private async Task<JsonElement?> SaveSnapshotAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.SnapshotRequest);
        LocalValidation.Validate(request);
        return LocalPayload.Encode(
            await _snapshots!.SaveSnapshotAsync(request, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.SnapshotInfo);
    }

    private async Task<JsonElement?> RestoreSnapshotAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.RestoreSnapshotRequest);
        LocalValidation.Validate(request);
        await _snapshots!.RestoreSnapshotAsync(request, cancellationToken).ConfigureAwait(false);
        return null;
    }

    private async Task<JsonElement?> DeleteSnapshotAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.DeleteSnapshotRequest);
        LocalValidation.Validate(request);
        await _snapshots!.DeleteSnapshotAsync(request, cancellationToken).ConfigureAwait(false);
        return null;
    }

    private JsonElement? GetBrokerClock() =>
        LocalPayload.Encode(_clockManager!.GetClock(), LocalManagementJsonContext.Default.BrokerClockStatus);

    private JsonElement? AdvanceBrokerClock(JsonElement? payload)
    {
        var request = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.AdvanceBrokerClockRequest);
        if (request.Target is { } target)
        {
            return LocalPayload.Encode(_clockManager!.AdvanceToDeadline(target),
                LocalManagementJsonContext.Default.BrokerClockStatus);
        }
        try
        {
            BrokerClockValidation.ValidateAdvance(request.Elapsed);
        }
        catch (ArgumentOutOfRangeException)
        {
            throw new ManagementException(ManagementError.InvalidRequest,
                "Advance duration must be positive and within the allowed limit.");
        }

        return LocalPayload.Encode(_clockManager!.Advance(request.Elapsed),
            LocalManagementJsonContext.Default.BrokerClockStatus);
    }

    private JsonElement? GetMissingEntities() =>
        LocalPayload.Encode(_activityReader!.GetMissingEntities(),
            LocalManagementJsonContext.Default.MissingEntitiesSnapshot);

    private JsonElement? TraceMessage(JsonElement? payload)
    {
        var query = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.MessageTraceQuery);
        LocalValidation.Validate(query);
        return LocalPayload.Encode(_activityReader!.TraceMessage(query),
            LocalManagementJsonContext.Default.MessageTraceResult);
    }

    private JsonElement? GetDeadLetterDeliveryHistory(JsonElement? payload)
    {
        var query = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.DeadLetterDeliveryQuery);
        LocalValidation.Validate(query);
        return LocalPayload.Encode(_activityReader!.GetDeadLetterDeliveryHistory(query),
            LocalManagementJsonContext.Default.DeadLetterDeliveryHistory);
    }

    private async Task<JsonElement?> ListWaitingEntitiesAsync(JsonElement? payload, CancellationToken cancellationToken)
    {
        var query = LocalPayload.DecodeRequired(payload, LocalManagementJsonContext.Default.WaitingEntitiesQuery);
        LocalValidation.Validate(query);
        return LocalPayload.Encode(
            await _reader.ListWaitingEntitiesAsync(query, cancellationToken).ConfigureAwait(false),
            LocalManagementJsonContext.Default.WaitingEntitiesPage);
    }
}
