using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.Net.Http.Headers;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

internal static class ManagementCommands
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true,
        AllowDuplicateProperties = false,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        Converters =
        {
            new JsonStringEnumConverter<EntityKind>(allowIntegerValues: false),
            new JsonStringEnumConverter<Subqueue>(allowIntegerValues: false),
            new JsonStringEnumConverter<DeliveryState>(allowIntegerValues: false),
            new JsonStringEnumConverter<DeliveryMode>(allowIntegerValues: false),
            new JsonStringEnumConverter<SettlementAction>(allowIntegerValues: false),
            new JsonStringEnumConverter<SettlementOutcome>(allowIntegerValues: false),
            new JsonStringEnumConverter<ManagementError>(allowIntegerValues: false),
            new JsonStringEnumConverter<RedriveOutcome>(allowIntegerValues: false),
            new JsonStringEnumConverter<RoutingHopOutcome>(allowIntegerValues: false),
            new JsonStringEnumConverter<RoutingPreviewIssueKind>(allowIntegerValues: false),
            new JsonStringEnumConverter<BrokerClockMode>(allowIntegerValues: false),
        },
    };
    private static readonly ManagementCommandJsonContext JsonContext = new(Json);

    internal sealed record CancelRequest(MessageKey Key, bool Confirm);
    internal sealed record SearchRequest(MessageSearchQuery Query,
        [property: JsonNumberHandling(JsonNumberHandling.AllowReadingFromString)] long FromSequence = 0);
    internal sealed record ClearFaultsRequest(bool Confirm);
    internal sealed record PreviewRoutingRequest(
        EntityId Destination,
        ReadOnlyMemory<byte> Body,
        IReadOnlyDictionary<string, PropertyValue>? ApplicationProperties = null,
        string? MessageId = null,
        string? CorrelationId = null,
        string? Subject = null,
        string? ContentType = null,
        string? ReplyTo = null,
        TimeSpan? TimeToLive = null,
        DateTimeOffset? ScheduledFor = null,
        string? SessionId = null,
        string? ReplyToSessionId = null,
        string? PartitionKey = null,
        bool Recursive = false,
        int? MaxDepth = null,
        int? MaxHops = null,
        int? MaxEvaluatedRules = null,
        int? MaxCopies = null,
        bool Explain = false
    )
    {
        public SendRequest ToSendRequest() => new(Destination, Body, ApplicationProperties, MessageId,
            CorrelationId, Subject, ContentType, ReplyTo, TimeToLive, ScheduledFor, SessionId,
            ReplyToSessionId, PartitionKey);

        public RoutingPreviewOptions ToOptions() => new(Recursive, MaxDepth, MaxHops, MaxEvaluatedRules, MaxCopies, Explain);
    }

    public static void MapManagementCommands(this IEndpointRouteBuilder routes, LocalManagementCapabilities capabilities)
    {
        var group = routes.MapGroup("/api/v1");
        group.MapPost("/search", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SearchRequest>(context, proof, JsonContext.SearchRequest, async (request, ct) =>
            {
                var reader = context.RequestServices.GetRequiredService<IManagementReader>();
                var page = reader is IExplorerManagement fast
                    ? await fast.SearchMessagesAsync(request.Query, request.FromSequence, ct)
                    : await reader.SearchMessagesAsync(request.Query, request.FromSequence, ct);
                return Results.Json(page, JsonContext.MessageSearchPage);
            }));
        if ((capabilities & LocalManagementCapabilities.RoutingPreview) != 0)
        {
            group.MapPost("/preview-routing", (HttpContext context, IAntiforgery proof) =>
                RunAsync<PreviewRoutingRequest>(context, proof, JsonContext.PreviewRoutingRequest, (request, ct) =>
                {
                    var routing = context.RequestServices.GetRequiredService<IRoutingPreview>();
                    var sendRequest = request.ToSendRequest();
                    var options = request.ToOptions();
                    var result = options.Recursive || options.Explain
                            || options.MaxDepth is not null || options.MaxHops is not null ||
                        options.MaxEvaluatedRules is not null || options.MaxCopies is not null
                        ? routing.Preview(sendRequest, options, ct)
                        : routing.Preview(sendRequest, ct);
                    return Task.FromResult(Results.Json(result, JsonContext.RoutingPreview));
                }));
        }

        if ((capabilities & LocalManagementCapabilities.Sender) != 0)
        {
            group.MapPost("/send", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SendRequest>(context, proof, JsonContext.SendRequest, async (request, ct) =>
                {
                    var sender = context.RequestServices.GetRequiredService<IMessageSender>();
                    return Results.Json(await sender.SendAsync(request, ct), JsonContext.SendResult);
                }));
        }
        if ((capabilities & LocalManagementCapabilities.Redrive) != 0)
        {
            group.MapPost("/redrive", (HttpContext context, IAntiforgery proof) =>
                RunAsync<RedriveRequest>(context, proof, JsonContext.RedriveRequest, async (request, ct) =>
                {
                    var redrive = context.RequestServices.GetRequiredService<IRedrive>();
                    return Results.Json(await redrive.RedriveAsync(request, ct), JsonContext.SendResult);
                }));
        }

        if ((capabilities & LocalManagementCapabilities.Sender) != 0)
        {
            group.MapPost("/cancel-scheduled", (HttpContext context, IAntiforgery proof) =>
                RunAsync<CancelRequest>(context, proof, JsonContext.CancelRequest, async (request, ct) =>
                {
                    if (!request.Confirm)
                    {
                        return Error(400, "InvalidRequest");
                    }

                    var sender = context.RequestServices.GetRequiredService<IMessageSender>();
                    await sender.CancelAsync(request.Key, ct);
                    return Results.NoContent();
                }));
        }

        if ((capabilities & LocalManagementCapabilities.Receiver) != 0)
        {
            group.MapPost("/receive", (HttpContext context, IAntiforgery proof) =>
                RunAsync<ReceiveRequest>(context, proof, JsonContext.ReceiveRequest, async (request, ct) =>
                {
                    var receiver = context.RequestServices.GetRequiredService<ReceiveSessions>().For(context).Receiver;
                    return Results.Json(await receiver.ReceiveAsync(request, ct), JsonContext.ReceiveResult);
                }));
            group.MapPost("/receive-deferred", (HttpContext context, IAntiforgery proof) =>
                RunAsync<DeferredRequest>(context, proof, JsonContext.DeferredRequest, async (request, ct) =>
                {
                    var receiver = context.RequestServices.GetRequiredService<ReceiveSessions>().For(context).Receiver;
                    return Results.Json(await receiver.ReceiveDeferredAsync(request, ct), JsonContext.ReceiveResult);
                }));
            group.MapPost("/settle", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SettlementRequest>(context, proof, JsonContext.SettlementRequest, async (request, ct) =>
                {
                    var receiver = context.RequestServices.GetRequiredService<ReceiveSessions>().For(context).Receiver;
                    var results = await receiver.SettleAsync(request, ct);
                    return Results.Json(results, JsonContext.SettlementResults);
                }));
        }

        if ((capabilities & LocalManagementCapabilities.Removal) != 0)
        {
            group.MapPost("/preview-redrive", (HttpContext context, IAntiforgery proof) =>
                RunAsync<RemovalSelection>(context, proof, JsonContext.RemovalSelection, (request, ct) =>
                {
                    var removal = RequireRemoval(context);
                    return Task.FromResult(Results.Json(removal.PreviewRedrive(request, ct), JsonContext.RedriveReview));
                }));
            group.MapPost("/redrive-batch", (HttpContext context, IAntiforgery proof) =>
                RunAsync<ConfirmRemoval>(context, proof, JsonContext.ConfirmRemoval, (request, ct) =>
                {
                    var removal = RequireRemoval(context);
                    return Task.FromResult(Results.Json(removal.Redrive(request, ct), JsonContext.RedriveResults));
                }));
            group.MapPost("/preview-removal", (HttpContext context, IAntiforgery proof) =>
                RunAsync<RemovalSelection>(context, proof, JsonContext.RemovalSelection, (request, ct) =>
                {
                    var removal = RequireRemoval(context);
                    return Task.FromResult(Results.Json(removal.Preview(request, ct), JsonContext.RemovalReview));
                }));
            group.MapPost("/remove", (HttpContext context, IAntiforgery proof) =>
                RunAsync<ConfirmRemoval>(context, proof, JsonContext.ConfirmRemoval, (request, ct) =>
                {
                    var removal = RequireRemoval(context);
                    return Task.FromResult(Results.Json(removal.Remove(request, ct), JsonContext.RemovalOutcome));
                }));
        }

        if ((capabilities & LocalManagementCapabilities.EntityManager) != 0)
        {
            group.MapPost("/entities", (HttpContext context, IAntiforgery proof) =>
                RunAsync<CreateEntity>(context, proof, JsonContext.CreateEntity, async (request, ct) =>
                {
                    var manager = context.RequestServices.GetRequiredService<IEntityManager>();
                    return Results.Json(await manager.CreateAsync(request, ct), JsonContext.EntitySnapshot, statusCode: 201);
                }));
            group.MapPut("/entity", (HttpContext context, IAntiforgery proof) =>
                RunAsync<UpdateEntity>(context, proof, JsonContext.UpdateEntity, async (request, ct) =>
                {
                    var manager = context.RequestServices.GetRequiredService<IEntityManager>();
                    return Results.Json(await manager.UpdateAsync(request, ct), JsonContext.EntitySnapshot);
                }));
            group.MapDelete("/entity", (HttpContext context, IAntiforgery proof) =>
                RunAsync<DeleteEntity>(context, proof, JsonContext.DeleteEntity, async (request, ct) =>
                {
                    var manager = context.RequestServices.GetRequiredService<IEntityManager>();
                    await manager.DeleteAsync(request, ct);
                    return Results.NoContent();
                }));
        }

        if ((capabilities & LocalManagementCapabilities.FaultInjection) != 0)
        {
            group.MapPost("/faults", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SaveFaultRule>(context, proof, JsonContext.SaveFaultRule, (request, ct) =>
                {
                    var faults = context.RequestServices.GetRequiredService<IFaultManager>();
                    return Task.FromResult(Results.Json(faults.AddRule(request), JsonContext.FaultRuleSet,
                        statusCode: 201));
                }));
            group.MapDelete("/faults/{id}", (HttpContext context, IAntiforgery proof, string id) =>
                RunValidatedAsync(context, proof, ct =>
                {
                    var faults = context.RequestServices.GetRequiredService<IFaultManager>();
                    return Task.FromResult(Results.Json(faults.RemoveRule(id), JsonContext.FaultRuleSet));
                }));
            group.MapDelete("/faults", (HttpContext context, IAntiforgery proof) =>
                RunAsync<ClearFaultsRequest>(context, proof, JsonContext.ClearFaultsRequest, (request, ct) =>
                {
                    if (!request.Confirm)
                    {
                        return Task.FromResult(Error(400, "InvalidRequest"));
                    }

                    var faults = context.RequestServices.GetRequiredService<IFaultManager>();
                    return Task.FromResult(Results.Json(faults.ClearRules(), JsonContext.FaultRuleSet));
                }));
        }

        if ((capabilities & LocalManagementCapabilities.RuleManager) != 0)
        {
            group.MapPost("/rules", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SaveRule>(context, proof, JsonContext.SaveRule, async (request, ct) =>
                {
                    var rules = context.RequestServices.GetRequiredService<IRuleManager>();
                    return Results.Json(await rules.CreateAsync(request, ct), JsonContext.RuleSet, statusCode: 201);
                }));
            group.MapPut("/rule", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SaveRule>(context, proof, JsonContext.SaveRule, async (request, ct) =>
                {
                    var rules = context.RequestServices.GetRequiredService<IRuleManager>();
                    return Results.Json(await rules.UpdateAsync(request, ct), JsonContext.RuleSet);
                }));
            group.MapDelete("/rule", (HttpContext context, IAntiforgery proof) =>
                RunAsync<DeleteRule>(context, proof, JsonContext.DeleteRule, async (request, ct) =>
                {
                    var rules = context.RequestServices.GetRequiredService<IRuleManager>();
                    return Results.Json(await rules.DeleteAsync(request, ct), JsonContext.RuleSet);
                }));
        }

        if ((capabilities & LocalManagementCapabilities.Snapshots) != 0)
        {
            group.MapPost("/snapshots", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SnapshotRequest>(context, proof, JsonContext.SnapshotRequest, async (request, ct) =>
                {
                    var snapshots = context.RequestServices.GetRequiredService<ISnapshotManager>();
                    return Results.Json(await snapshots.SaveSnapshotAsync(request, ct), JsonContext.SnapshotInfo,
                        statusCode: 201);
                }));
            group.MapPost("/snapshots/restore", (HttpContext context, IAntiforgery proof) =>
                RunAsync<RestoreSnapshotRequest>(context, proof, JsonContext.RestoreSnapshotRequest,
                    async (request, ct) =>
                    {
                        var snapshots = context.RequestServices.GetRequiredService<ISnapshotManager>();
                        await snapshots.RestoreSnapshotAsync(request, ct);
                        return Results.NoContent();
                    }));
            group.MapDelete("/snapshots", (HttpContext context, IAntiforgery proof) =>
                RunAsync<DeleteSnapshotRequest>(context, proof, JsonContext.DeleteSnapshotRequest,
                    async (request, ct) =>
                    {
                        var snapshots = context.RequestServices.GetRequiredService<ISnapshotManager>();
                        await snapshots.DeleteSnapshotAsync(request, ct);
                        return Results.NoContent();
                    }));
        }

        if ((capabilities & LocalManagementCapabilities.ManualClock) != 0)
        {
            group.MapPost("/clock/advance", (HttpContext context, IAntiforgery proof) =>
                RunAsync<AdvanceBrokerClockRequest>(context, proof, JsonContext.AdvanceBrokerClockRequest,
                    (request, ct) =>
                    {
                        BrokerClockValidation.ValidateAdvance(request.Elapsed);
                        var clock = context.RequestServices.GetRequiredService<IBrokerClockManager>();
                        return Task.FromResult(Results.Json(clock.Advance(request.Elapsed),
                            JsonContext.BrokerClockStatus));
                    }));
        }
    }

    private static IRemovalSession RequireRemoval(HttpContext context) =>
        context.RequestServices.GetRequiredService<ReceiveSessions>().For(context).Removal
        ?? throw new ManagementException(ManagementError.InvalidRequest, "Message removal is unavailable.");

    private static async Task<IResult> RunAsync<T>(HttpContext context, IAntiforgery proof,
        JsonTypeInfo<T> jsonTypeInfo, Func<T, CancellationToken, Task<IResult>> execute) where T : class
    {
        var request = context.Request;
        if (!MediaTypeHeaderValue.TryParse(request.ContentType, out var type) ||
            !type.MediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase) ||
            type.Parameters.Count > 1 || (type.Parameters.Count == 1 &&
                !type.Charset.Equals("utf-8", StringComparison.OrdinalIgnoreCase)))
        {
            return Error(415, "UnsupportedMediaType");
        }

        if (!await proof.IsRequestValidAsync(context))
        {
            return Error(403, "Forbidden");
        }

        var ct = context.RequestAborted;
        try
        {
            var command = await JsonSerializer.DeserializeAsync(request.Body, jsonTypeInfo, ct);
            return command is null ? Error(400, "InvalidRequest") : await execute(command, ct);
        }
        catch (JsonException)
        {
            return Error(400, "InvalidRequest");
        }
        catch (BadHttpRequestException ex) when (ex.StatusCode == 413)
        {
            return Error(413, "RequestTooLarge");
        }
        catch (ManagementException ex)
        {
            return MapManagementError(ex);
        }
        catch (ArgumentException)
        {
            return Error(400, "InvalidRequest");
        }
    }

    private static async Task<IResult> RunValidatedAsync(HttpContext context, IAntiforgery proof,
        Func<CancellationToken, Task<IResult>> execute)
    {
        if (!await proof.IsRequestValidAsync(context))
        {
            return Error(403, "Forbidden");
        }

        var ct = context.RequestAborted;
        try
        {
            return await execute(ct);
        }
        catch (ManagementException ex)
        {
            return MapManagementError(ex);
        }
        catch (ArgumentException)
        {
            return Error(400, "InvalidRequest");
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
    }

    private static IResult MapManagementError(ManagementException ex) =>
        Error(ex.Error switch
        {
            ManagementError.InvalidRequest => 400,
            ManagementError.NotFound => 404,
            ManagementError.StaleTarget => 409,
            _ => 503,
            }, ex.Error.ToString());

    private static IResult Error(int status, string code) =>
        Results.Json(new ErrorResponse(code), JsonContext.ErrorResponse, statusCode: status);
}
