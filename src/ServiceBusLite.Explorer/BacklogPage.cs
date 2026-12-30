using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

internal sealed record BacklogRow(EntitySummary Entity, EntityId? Parent, MessageCounts Counts)
{
    public string Name => Parent is null ? Entity.Id.Name : $"{Parent.Name} / {Entity.Id.Name}";

    public string Link => EntityList.Link(Entity.Id, Parent);

    public string DeadLetterLink => $"{Link}&subqueue=DeadLetter";
}

internal sealed record BacklogPage(List<BacklogRow> Rows, EntityQuery[] Next)
{
    private const int PageSize = 8;

    public static async Task<BacklogPage> LoadAsync(IManagementReader reader, EntityQuery[]? start, CancellationToken token)
    {
        var pending = new Queue<EntityQuery>(start ??
            [new(EntityKind.Queue, Limit: PageSize, IncludeCounts: true),
             new(EntityKind.Topic, Limit: PageSize, IncludeCounts: true)]);
        var rows = new List<BacklogRow>();

        // Request inline counts per page so each broker round trip avoids N+1 GetCountsAsync calls.
        for (int i = 0; i < 4 && pending.TryDequeue(out var query); i++)
        {
            var effectiveQuery = query.IncludeCounts ? query : query with { IncludeCounts = true };
            var page = await reader.ListEntitiesAsync(effectiveQuery, token);
            foreach (var entity in page.Items)
            {
                var counts = entity.Counts ?? await reader.GetCountsAsync(entity.Id, token);
                rows.Add(new(entity, effectiveQuery.Parent, counts));
                if (entity.Id.Kind == EntityKind.Topic)
                {
                    pending.Enqueue(new(EntityKind.Subscription, entity.Id, Limit: PageSize, IncludeCounts: true));
                }
            }
            if (page.Continuation is not null)
            {
                pending.Enqueue(effectiveQuery with { Continuation = page.Continuation });
            }
        }
        return new(rows, [.. pending]);
    }
}
