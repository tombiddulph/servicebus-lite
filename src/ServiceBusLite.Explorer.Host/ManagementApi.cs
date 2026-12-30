using System.Globalization;
using Microsoft.AspNetCore.Antiforgery;
using Microsoft.AspNetCore.Http.Features;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

internal static class ManagementApi
{
    public static void MapManagementApi(this IEndpointRouteBuilder routes, LocalManagementCapabilities capabilities)
    {
        var reads = routes.MapGroup("/api/v1").AddEndpointFilter(GuardRead);
        reads.MapGet("/antiforgery", (HttpContext context, IAntiforgery antiforgery) =>
            Results.Json(new AntiforgeryResponse(antiforgery.GetAndStoreTokens(context).RequestToken),
                ManagementApiJsonContext.Default.AntiforgeryResponse));
        reads.MapGet("/namespace", async (SharedManagementClient client, CancellationToken ct) =>
            Results.Json(await client.GetBrokerAsync(ct), ManagementApiJsonContext.Default.BrokerSummary));
        if ((capabilities & LocalManagementCapabilities.EntityManager) != 0)
        {
            reads.MapGet("/entity", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
            {
                var q = request.Query;
                CheckFields(q, "kind", "name", "topic");
                var kind = Choice<EntityKind>(q, "kind");
                if ((kind == EntityKind.Subscription) != q.ContainsKey("topic"))
                {
                    throw Invalid();
                }

                var target = new EntityTarget(kind, Required(q, "name"),
                    kind == EntityKind.Subscription ? Required(q, "topic") : null);
                return Results.Json(await client.GetEntityAsync(target, ct), ManagementApiJsonContext.Default.EntitySnapshot);
            });
        }
        if ((capabilities & LocalManagementCapabilities.RuleManager) != 0)
        {
            reads.MapGet("/rules", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
            {
                var q = request.Query;
                CheckFields(q, "topic", "subscription");
                var target = new EntityTarget(EntityKind.Subscription, Required(q, "subscription"), Required(q, "topic"));
                return Results.Json(await client.GetRulesAsync(target, ct), ManagementApiJsonContext.Default.RuleSet);
            });
        }
        if ((capabilities & LocalManagementCapabilities.Snapshots) != 0)
        {
            reads.MapGet("/snapshots", async (SharedManagementClient client, CancellationToken ct) =>
                Results.Json(await client.ListSnapshotsAsync(ct), ManagementApiJsonContext.Default.SnapshotList));
        }
        if ((capabilities & LocalManagementCapabilities.FaultInjection) != 0)
        {
            reads.MapGet("/faults", async (SharedManagementClient client, CancellationToken ct) =>
                Results.Json(await client.GetFaultRulesAsync(ct), ManagementApiJsonContext.Default.FaultRuleSet));
        }
        if ((capabilities & LocalManagementCapabilities.ManualClock) != 0)
        {
            reads.MapGet("/clock", async (SharedManagementClient client, CancellationToken ct) =>
                Results.Json(await client.GetClockAsync(ct), ManagementApiJsonContext.Default.BrokerClockStatus));
        }
        reads.MapGet("/entities", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
        {
            var q = request.Query;
            CheckFields(q, "kind", "topic", "topicInstanceId", "search", "continuation", "limit", "exactName");
            var kind = Choice<EntityKind>(q, "kind");
            EntityId? parent = null;
            if (kind == EntityKind.Subscription)
            {
                parent = new(EntityKind.Topic, Required(q, "topic"), Instance(q, "topicInstanceId"));
            }
            else if (q.ContainsKey("topic") || q.ContainsKey("topicInstanceId"))
            {
                throw Invalid();
            }

            var exactName = q.ContainsKey("exactName") && Boolean(q, "exactName");
            var query = new EntityQuery(kind, parent, q["search"], q["continuation"], Limit(q), exactName);
            return Results.Json(await client.ListEntitiesAsync(query, ct), ManagementApiJsonContext.Default.EntityPage);
        });
        reads.MapGet("/counts", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
        {
            CheckFields(request.Query, "kind", "name", "instanceId", "topic");
            return Results.Json(await client.GetCountsAsync(Target(request.Query), ct),
                ManagementApiJsonContext.Default.MessageCounts);
        });
        reads.MapGet("/messages", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
        {
            var q = request.Query;
            CheckFields(q, "kind", "name", "instanceId", "topic", "subqueue", "state", "fromSequence", "limit");
            var target = Target(q);
            DeliveryState? state = q.ContainsKey("state") ? Choice<DeliveryState>(q, "state") : null;
            if (target.Kind == EntityKind.Topic && state is not (null or DeliveryState.Scheduled))
            {
                throw Invalid();
            }

            var query = new MessageQuery(target, Store(q, target), state,
                q.ContainsKey("fromSequence") ? Number(q, "fromSequence") : 0, Limit(q));
            return Results.Json(await client.ListMessagesAsync(query, ct),
                ManagementApiJsonContext.Default.MessagePage);
        });
        reads.MapGet("/message", (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
            Detail(request.Query, client, download: false, ct));
        reads.MapGet("/body", (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
            Detail(request.Query, client, download: true, ct));
        if ((capabilities & LocalManagementCapabilities.Activity) != 0)
        {
            reads.MapGet("/missing-entities", async (SharedManagementClient client, CancellationToken ct) =>
                Results.Json(await client.GetMissingEntitiesAsync(ct),
                    ManagementApiJsonContext.Default.MissingEntitiesSnapshot));
            reads.MapGet("/trace", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
            {
                var q = request.Query;
                CheckFields(q, "brokerInstanceId", "entity", "sequenceNumber", "publicationId",
                    "messageId", "correlationId", "traceId", "maxEvents", "maxRelated", "maxCandidates");
                Guid? brokerInstanceId = q.ContainsKey("brokerInstanceId") ? Instance(q, "brokerInstanceId") : null;
                string? entity = q.ContainsKey("entity") ? Required(q, "entity") : null;
                long? sequenceNumber = q.ContainsKey("sequenceNumber") ? Number(q, "sequenceNumber") : null;
                Guid? publicationId = q.ContainsKey("publicationId") ? Instance(q, "publicationId") : null;
                string? messageId = q.ContainsKey("messageId") ? Required(q, "messageId") : null;
                string? correlationId = q.ContainsKey("correlationId") ? Required(q, "correlationId") : null;
                string? traceId = q.ContainsKey("traceId") ? Required(q, "traceId") : null;
                int maxEvents = q.ContainsKey("maxEvents") ? BoundedInt(q, "maxEvents", 1, 256) : 100;
                int maxRelated = q.ContainsKey("maxRelated") ? BoundedInt(q, "maxRelated", 1, 50) : 25;
                int maxCandidates = q.ContainsKey("maxCandidates") ? BoundedInt(q, "maxCandidates", 1, 50) : 25;
                var query = new MessageTraceQuery(brokerInstanceId, entity, sequenceNumber, publicationId,
                    messageId, correlationId, traceId, maxEvents, maxRelated, maxCandidates);
                return Results.Json(await client.TraceMessageAsync(query, ct),
                    ManagementApiJsonContext.Default.MessageTraceResult);
            });
            reads.MapGet("/dead-letter-history", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
            {
                var q = request.Query;
                CheckFields(q, "brokerInstanceId", "entity", "sequenceNumber", "maxAttempts", "maxEvents", "maxRelated");
                Guid? brokerInstanceId = q.ContainsKey("brokerInstanceId") ? Instance(q, "brokerInstanceId") : null;
                string entity = Required(q, "entity");
                long sequenceNumber = Number(q, "sequenceNumber");
                if (sequenceNumber == 0)
                {
                    throw Invalid();
                }

                int maxAttempts = q.ContainsKey("maxAttempts") ? BoundedInt(q, "maxAttempts", 1, 100) : 64;
                int maxEvents = q.ContainsKey("maxEvents") ? BoundedInt(q, "maxEvents", 1, 256) : 100;
                int maxRelated = q.ContainsKey("maxRelated") ? BoundedInt(q, "maxRelated", 1, 25) : 10;
                var query = new DeadLetterDeliveryQuery(entity, sequenceNumber, brokerInstanceId,
                    maxAttempts, maxEvents, maxRelated);
                return Results.Json(await client.GetDeadLetterDeliveryHistoryAsync(query, ct),
                    ManagementApiJsonContext.Default.DeadLetterDeliveryHistory);
            });
        }
        reads.MapGet("/waiting-entities", async (HttpRequest request, SharedManagementClient client, CancellationToken ct) =>
        {
            var q = request.Query;
            CheckFields(q, "kind", "topic", "search", "includePaused", "includeSessionEntities", "limit");
            EntityKind? kind = q.ContainsKey("kind") ? Choice<EntityKind>(q, "kind") : null;
            var topic = q.ContainsKey("topic") ? Required(q, "topic") : null;
            var search = q.ContainsKey("search") ? q["search"].FirstOrDefault() : null;
            var includePaused = !q.ContainsKey("includePaused") || Boolean(q, "includePaused");
            var includeSession = !q.ContainsKey("includeSessionEntities") || Boolean(q, "includeSessionEntities");
            var limit = q.ContainsKey("limit") ? WaitingLimit(q) : WaitingEntitiesOperations.DefaultLimit;
            var query = new WaitingEntitiesQuery(kind, topic, search, includePaused, includeSession, limit);
            WaitingEntitiesOperations.Validate(query);
            var page = await client.ListWaitingEntitiesAsync(query, ct);
            return Results.Json(page, ManagementApiJsonContext.Default.WaitingEntitiesPage);
        });
    }

    private static async Task<IResult> Detail(IQueryCollection q, SharedManagementClient client, bool download, CancellationToken ct)
    {
        CheckFields(q, "kind", "name", "instanceId", "topic", "subqueue", "sequenceNumber");
        var target = Target(q);
        var sequence = Number(q, "sequenceNumber");
        if (sequence == 0)
        {
            throw Invalid();
        }

        var detail = await client.GetMessageAsync(new(target, Store(q, target), sequence), ct);
        if (detail.Body.Length > 256 * 1024)
        {
            return Error("PayloadTooLarge", 413);
        }

        return download
            ? Results.Bytes(detail.Body, "application/octet-stream", "message.bin")
            : Results.Json(detail, ManagementApiJsonContext.Default.MessageDetail);
    }

    private static async ValueTask<object?> GuardRead(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var http = context.HttpContext;
        if (http.Features.Get<IHttpRequestBodyDetectionFeature>()?.CanHaveBody == true)
        {
            return Error("RequestTooLarge", 413);
        }

        try
        {
            return await next(context);
        }
        catch (OperationCanceledException) when (http.RequestAborted.IsCancellationRequested)
        {
            throw;
        }
        catch (ManagementException ex)
        {
            return ex.Error switch
            {
                ManagementError.InvalidRequest => Error("InvalidRequest", 400),
                ManagementError.NotFound => Error("NotFound", 404),
                ManagementError.StaleTarget => Error("StaleTarget", 409),
                ManagementError.Busy => Error("Busy", 503),
                _ => Error("Unavailable", 503)
            };
        }
        catch (Exception)
        {
            return Error("Unavailable", 503);
        }
    }

    private static IResult Error(string code, int status) =>
        Results.Json(new ErrorResponse(code), ManagementApiJsonContext.Default.ErrorResponse, statusCode: status);

    private static ManagementException Invalid() => new(ManagementError.InvalidRequest, "Invalid query.");

    private static void CheckFields(IQueryCollection q, params ReadOnlySpan<string> fields)
    {
        foreach (var pair in q)
        {
            if (pair.Value.Count != 1 || !fields.Contains(pair.Key, StringComparer.OrdinalIgnoreCase))
            {
                throw Invalid();
            }
        }
    }

    private static EntityId Target(IQueryCollection q)
    {
        var kind = Choice<EntityKind>(q, "kind");
        if (kind != EntityKind.Subscription && q.ContainsKey("topic"))
        {
            throw Invalid();
        }

        return new(kind, Required(q, "name"), Instance(q, "instanceId"),
            kind == EntityKind.Subscription ? Required(q, "topic") : null);
    }

    private static Subqueue Store(IQueryCollection q, EntityId target)
    {
        var subqueue = Choice<Subqueue>(q, "subqueue");
        return target.Kind == EntityKind.Topic && subqueue != Subqueue.Main ? throw Invalid() : subqueue;
    }

    private static string Required(IQueryCollection q, string field) =>
        q[field].FirstOrDefault() is { } value && !string.IsNullOrWhiteSpace(value) ? value : throw Invalid();

    private static Guid Instance(IQueryCollection q, string field) =>
        Guid.TryParseExact(Required(q, field), "D", out var id) && id != Guid.Empty ? id : throw Invalid();

    private static T Choice<T>(IQueryCollection q, string field) where T : struct, Enum
    {
        var text = Required(q, field);
        return Enum.TryParse<T>(text, ignoreCase: true, out var value) &&
            text.Equals(Enum.GetName(value), StringComparison.OrdinalIgnoreCase) ? value : throw Invalid();
    }

    private static long Number(IQueryCollection q, string field) =>
        long.TryParse(Required(q, field), NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : throw Invalid();

    private static bool Boolean(IQueryCollection q, string field) =>
        bool.TryParse(Required(q, field), out var value) ? value : throw Invalid();

    private static int Limit(IQueryCollection q)
    {
        var limit = q.ContainsKey("limit") ? Number(q, "limit") : 100;
        return limit is >= 1 and <= 100 ? (int)limit : throw Invalid();
    }

    private static int BoundedInt(IQueryCollection q, string field, int min, int max)
    {
        var value = Number(q, field);
        return value >= min && value <= max ? (int)value : throw Invalid();
    }

    private static int WaitingLimit(IQueryCollection q)
    {
        var limit = Number(q, "limit");
        return limit is >= 1 and <= WaitingEntitiesOperations.MaxLimit ? (int)limit : throw Invalid();
    }
}
