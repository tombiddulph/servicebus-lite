using System.Text.Json;
using System.Text.Json.Serialization;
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
        Converters = { new JsonStringEnumConverter(allowIntegerValues: false) }
    };

    private sealed record CancelRequest(MessageKey Key, bool Confirm);
    private sealed record SearchRequest(MessageSearchQuery Query,
        [property: JsonNumberHandling(JsonNumberHandling.AllowReadingFromString)] long FromSequence = 0);

    public static void MapManagementCommands(this IEndpointRouteBuilder routes, IMessageSender sender)
    {
        var group = routes.MapGroup("/api/v1");
        var reader = routes.ServiceProvider.GetRequiredService<IManagementReader>();
        group.MapPost("/search", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SearchRequest>(context, proof, async (request, ct) =>
                Results.Json(await reader.SearchMessagesAsync(request.Query, request.FromSequence, ct), Json)));
        if (sender is IRoutingPreview routing)
        {
            group.MapPost("/preview-routing", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SendRequest>(context, proof, (request, ct) =>
                    Task.FromResult(Results.Json(routing.Preview(request, ct), Json))));
        }

        group.MapPost("/send", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SendRequest>(context, proof, async (request, ct) =>
                Results.Json(await sender.SendAsync(request, ct), Json)));
        if (sender is IRedrive redrive)
        {
            group.MapPost("/redrive", (HttpContext context, IAntiforgery proof) =>
                RunAsync<RedriveRequest>(context, proof, async (request, ct) =>
                    Results.Json(await redrive.RedriveAsync(request, ct), Json)));
        }

        group.MapPost("/cancel-scheduled", (HttpContext context, IAntiforgery proof) =>
            RunAsync<CancelRequest>(context, proof, async (request, ct) =>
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
                RunAsync<ReceiveRequest>(context, proof, async (request, ct) =>
                    Results.Json(await sessions.For(context).Receiver.ReceiveAsync(request, ct), Json)));
            group.MapPost("/receive-deferred", (HttpContext context, IAntiforgery proof) =>
                RunAsync<DeferredRequest>(context, proof, async (request, ct) =>
                    Results.Json(await sessions.For(context).Receiver.ReceiveDeferredAsync(request, ct), Json)));
            group.MapPost("/settle", (HttpContext context, IAntiforgery proof) =>
                RunAsync<SettlementRequest>(context, proof, async (request, ct) =>
                    Results.Json(await sessions.For(context).Receiver.SettleAsync(request, ct), Json)));
            if (sender is IMessageRemoval)
            {
                group.MapPost("/preview-redrive", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<RemovalSelection>(context, proof, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.PreviewRedrive(request, ct), Json))));
                group.MapPost("/redrive-batch", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<ConfirmRemoval>(context, proof, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.Redrive(request, ct), Json))));
                group.MapPost("/preview-removal", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<RemovalSelection>(context, proof, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.Preview(request, ct), Json))));
                group.MapPost("/remove", (HttpContext context, IAntiforgery proof) =>
                    RunAsync<ConfirmRemoval>(context, proof, (request, ct) =>
                        Task.FromResult(Results.Json(sessions.For(context).Removal!.Remove(request, ct), Json))));
            }
        }

        if (routes.ServiceProvider.GetService<IEntityManager>() is not { } manager)
        {
            return;
        }

        group.MapPost("/entities", (HttpContext context, IAntiforgery proof) =>
            RunAsync<CreateEntity>(context, proof, async (request, ct) =>
                Results.Json(await manager.CreateAsync(request, ct), Json, statusCode: 201)));
        group.MapPut("/entity", (HttpContext context, IAntiforgery proof) =>
            RunAsync<UpdateEntity>(context, proof, async (request, ct) =>
                Results.Json(await manager.UpdateAsync(request, ct), Json)));
        group.MapDelete("/entity", (HttpContext context, IAntiforgery proof) =>
            RunAsync<DeleteEntity>(context, proof, async (request, ct) =>
            {
                await manager.DeleteAsync(request, ct);
                return Results.NoContent();
            }));

        if (routes.ServiceProvider.GetService<IRuleManager>() is not { } rules)
        {
            return;
        }

        group.MapPost("/rules", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SaveRule>(context, proof, async (request, ct) =>
                Results.Json(await rules.CreateAsync(request, ct), Json, statusCode: 201)));
        group.MapPut("/rule", (HttpContext context, IAntiforgery proof) =>
            RunAsync<SaveRule>(context, proof, async (request, ct) =>
                Results.Json(await rules.UpdateAsync(request, ct), Json)));
        group.MapDelete("/rule", (HttpContext context, IAntiforgery proof) =>
            RunAsync<DeleteRule>(context, proof, async (request, ct) =>
                Results.Json(await rules.DeleteAsync(request, ct), Json)));
    }

    private static async Task<IResult> RunAsync<T>(HttpContext context, IAntiforgery proof,
        Func<T, CancellationToken, Task<IResult>> execute) where T : class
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
            var command = await JsonSerializer.DeserializeAsync<T>(request.Body, Json, ct);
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

    private static IResult Error(int status, string code) => Results.Json(new { code }, statusCode: status);
}
