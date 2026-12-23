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
            [new(EntityKind.Queue, Limit: PageSize), new(EntityKind.Topic, Limit: PageSize)]);
        var rows = new List<BacklogRow>();

        // Each count inspects one store under the broker lock. Cap both list and count calls per refresh.
        for (int i = 0; i < 4 && pending.TryDequeue(out var query); i++)
        {
            var page = await reader.ListEntitiesAsync(query, token);
            foreach (var entity in page.Items)
            {
                var counts = await reader.GetCountsAsync(entity.Id, token);
                rows.Add(new(entity, query.Parent, counts));
                if (entity.Id.Kind == EntityKind.Topic)
                {
                    pending.Enqueue(new(EntityKind.Subscription, entity.Id, Limit: PageSize));
                }
            }
            if (page.Continuation is not null)
            {
                pending.Enqueue(query with { Continuation = page.Continuation });
            }
        }
        return new(rows, [.. pending]);
    }
}
