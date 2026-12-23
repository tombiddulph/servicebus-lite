using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.Net.Http.Headers;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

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
            new JsonStringEnumConverter<RedriveOutcome>(allowIntegerValues: false)
        }
    };
    private static readonly ManagementCommandJsonContext JsonContext = new(Json);

    internal sealed record CancelRequest(MessageKey Key, bool Confirm);
    internal sealed record SearchRequest(MessageSearchQuery Query,
        [property: JsonNumberHandling(JsonNumberHandling.AllowReadingFromString)] long FromSequence = 0);

    public static void MapManagementCommands(this IEndpointRouteBuilder routes, IMessageSender sender)
    {
        var group = routes.MapGroup("/api/v1");
        var reader = routes.ServiceProvider.GetRequiredService<IManagementReader>();
        group.MapPost("/search", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SearchRequest>(context, proof, JsonContext.SearchRequest, async (request, ct) =>
                Results.Json(await reader.SearchMessagesAsync(request.Query, request.FromSequence, ct),
                    JsonContext.MessageSearchPage)));
        if (sender is IRoutingPreview routing)
        {
            group.MapPost("/preview-routing", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SendRequest>(context, proof, JsonContext.SendRequest, (request, ct) =>
                    Task.FromResult(Results.Json(routing.Preview(request, ct), JsonContext.RoutingPreview))));
        }

        group.MapPost("/send", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SendRequest>(context, proof, JsonContext.SendRequest, async (request, ct) =>
                Results.Json(await sender.SendAsync(request, ct), JsonContext.SendResult)));
        if (sender is IRedrive redrive)
        {
            group.MapPost("/redrive", (HttpContext context, IAntiforgery proof) =>
                RunAsync<RedriveRequest>(context, proof, JsonContext.RedriveRequest, async (request, ct) =>
                    Results.Json(await redrive.RedriveAsync(request, ct), JsonContext.SendResult)));
        }

        group.MapPost("/cancel-scheduled", (HttpContext context, IAntiforgery proof) =>
            RunAsync<CancelRequest>(context, proof, JsonContext.CancelRequest, async (request, ct) =>
            {
                if (!request.Confirm)
                {
                    return Error(400, "InvalidRequest");
                }

                await sender.CancelAsync(request.Key, ct);
                return Results.NoContent();
            }));

        if (routes.ServiceProvider.GetService<ReceiveSessions>() is { } sessions)
        {
            group.MapPost("/receive", (HttpContext context, IAntiforgery proof) =>
                RunAsync<ReceiveRequest>(context, proof, JsonContext.ReceiveRequest, async (request, ct) =>
                    Results.Json(await sessions.For(context).Receiver.ReceiveAsync(request, ct), JsonContext.ReceiveResult)));
            group.MapPost("/receive-deferred", (HttpContext context, IAntiforgery proof) =>
                RunAsync<DeferredRequest>(context, proof, JsonContext.DeferredRequest, async (request, ct) =>
                    Results.Json(await sessions.For(context).Receiver.ReceiveDeferredAsync(request, ct), JsonContext.ReceiveResult)));
            group.MapPost("/settle", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SettlementRequest>(context, proof, JsonContext.SettlementRequest, async (request, ct) =>
                    Results.Json(await sessions.For(context).Receiver.SettleAsync(request, ct), JsonContext.SettlementResults)));
            if (sender is IMessageRemoval)
            {
                group.MapPost("/preview-redrive", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<RemovalSelection>(context, proof, JsonContext.RemovalSelection, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.PreviewRedrive(request, ct), JsonContext.RedriveReview))));
                group.MapPost("/redrive-batch", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<ConfirmRemoval>(context, proof, JsonContext.ConfirmRemoval, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.Redrive(request, ct), JsonContext.RedriveResults))));
                group.MapPost("/preview-removal", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<RemovalSelection>(context, proof, JsonContext.RemovalSelection, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.Preview(request, ct), JsonContext.RemovalReview))));
                group.MapPost("/remove", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<ConfirmRemoval>(context, proof, JsonContext.ConfirmRemoval, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.Remove(request, ct), JsonContext.RemovalOutcome))));
            }
        }

        if (routes.ServiceProvider.GetService<IEntityManager>() is not { } manager)
        {
            return;
        }

        group.MapPost("/entities", (HttpContext context, IAntiforgery proof) =>
            RunAsync<CreateEntity>(context, proof, JsonContext.CreateEntity, async (request, ct) =>
                Results.Json(await manager.CreateAsync(request, ct), JsonContext.EntitySnapshot, statusCode: 201)));
        group.MapPut("/entity", (HttpContext context, IAntiforgery proof) =>
            RunAsync<UpdateEntity>(context, proof, JsonContext.UpdateEntity, async (request, ct) =>
                Results.Json(await manager.UpdateAsync(request, ct), JsonContext.EntitySnapshot)));
        group.MapDelete("/entity", (HttpContext context, IAntiforgery proof) =>
            RunAsync<DeleteEntity>(context, proof, JsonContext.DeleteEntity, async (request, ct) =>
            {
                await manager.DeleteAsync(request, ct);
                return Results.NoContent();
            }));

        if (routes.ServiceProvider.GetService<IRuleManager>() is not { } rules)
        {
            return;
        }

        group.MapPost("/rules", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SaveRule>(context, proof, JsonContext.SaveRule, async (request, ct) =>
                Results.Json(await rules.CreateAsync(request, ct), JsonContext.RuleSet, statusCode: 201)));
        group.MapPut("/rule", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SaveRule>(context, proof, JsonContext.SaveRule, async (request, ct) =>
                Results.Json(await rules.UpdateAsync(request, ct), JsonContext.RuleSet)));
        group.MapDelete("/rule", (HttpContext context, IAntiforgery proof) =>
            RunAsync<DeleteRule>(context, proof, JsonContext.DeleteRule, async (request, ct) =>
                Results.Json(await rules.DeleteAsync(request, ct), JsonContext.RuleSet)));
    }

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
            return Error(ex.Error switch
            {
                ManagementError.InvalidRequest => 400,
                ManagementError.NotFound => 404,
                ManagementError.StaleTarget => 409,
                _ => 503
            }, ex.Error.ToString());
        }
    }

    private static IResult Error(int status, string code) =>
        Results.Json(new ErrorResponse(code), JsonContext.ErrorResponse, statusCode: status);
}
