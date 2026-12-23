using ServiceBusLite.Management;

namespace ServiceBusLite.Fixtures;

/// <summary>One isolated, deterministic namespace per component or API test.</summary>
public sealed class ManagementExamples : IManagementReader
{
    public static readonly EntityId Orders = new(EntityKind.Queue, "orders", Guid.Parse("10000000-0000-0000-0000-000000000001"));
    public static readonly EntityId Events = new(EntityKind.Topic, "events", Guid.Parse("10000000-0000-0000-0000-000000000002"));
    public static readonly EntityId All = new(EntityKind.Subscription, "all", Guid.Parse("10000000-0000-0000-0000-000000000003"), "events");
    public static readonly EntityId West = new(EntityKind.Subscription, "west", Guid.Parse("10000000-0000-0000-0000-000000000004"), "events");
    public static readonly DateTimeOffset Now = new(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);

    public bool Ready { get; set; } = true;
    public ManagementError? Failure { get; set; }
    public List<EntitySummary> Entities { get; } =
    [
        new(Orders, ConfigurationOwned: false, CanEdit: true, CanSend: true, CanReceive: true),
        new(Events, ConfigurationOwned: true, CanEdit: false, CanSend: true, CanReceive: false),
        new(All, ConfigurationOwned: true, CanEdit: false, CanSend: false, CanReceive: true),
        new(West, ConfigurationOwned: true, CanEdit: false, CanSend: false, CanReceive: true)
    ];
    public List<MessageDetail> Messages { get; } =
    [
        Example(Orders, 42),
        Example(Orders, 45),
        Example(Orders, 42, Subqueue.DeadLetter),
        Example(All, 1),
        Example(West, 1)
    ];

    public static MessageDetail Example(EntityId entity, long sequence, Subqueue subqueue = Subqueue.Main)
    {
        var properties = new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") };
        if (entity == West)
        {
            properties["routed"] = new("string", "yes");
        }

        bool expired = subqueue == Subqueue.DeadLetter;
        var summary = new MessageSummary(new(entity, subqueue, sequence), DeliveryState.Active, Now.AddMinutes(-5),
            DeliveryCount: 0, EncodedSize: 128, MessageId: "order-97", Subject: "created", ContentType: "application/json",
            DeadLetterReason: expired ? "MessageTimeToLiveExpired" : null);
        return new(summary, """{"orderId":97}"""u8.ToArray(),
            new Dictionary<string, PropertyValue> { ["subject"] = new("string", "created") },
            properties, new Dictionary<string, PropertyValue>(), expired ? "Message TTL elapsed." : null);
    }

    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
    {
        Check(null, cancellationToken);
        return Task.FromResult(new BrokerSummary(Ready, "test", "in-memory", Now.AddHours(-1)));
    }

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
    {
        Check(query.Parent, cancellationToken);
        var entities = Entities.Where(e => e.Id.Kind == query.Kind && e.Id.Topic == query.Parent?.Name &&
            e.Id.Name.Contains(query.Search ?? "", StringComparison.OrdinalIgnoreCase));
        var items = entities.SkipWhile(e => query.Continuation is not null && e.Id.Name != query.Continuation)
            .Take(query.Limit + 1).ToArray();
        return Task.FromResult(new EntityPage([.. items.Take(query.Limit)], items.ElementAtOrDefault(query.Limit)?.Id.Name));
    }

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken)
    {
        Check(entity, cancellationToken);
        var rows = Messages.Select(m => m.Summary).Where(m => m.Key.Entity == entity).ToArray();
        int Count(DeliveryState state) => rows.Count(m => m.Key.Subqueue == Subqueue.Main && m.State == state);
        return Task.FromResult(new MessageCounts(Count(DeliveryState.Active), Count(DeliveryState.Locked),
            Count(DeliveryState.Deferred), Count(DeliveryState.Scheduled), rows.Count(m => m.Key.Subqueue == Subqueue.DeadLetter), Now));
    }

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken)
    {
        Check(query.Entity, cancellationToken);
        var rows = Messages.Select(m => m.Summary)
            .Where(m => m.Key.Entity == query.Entity && m.Key.Subqueue == query.Subqueue &&
                m.Key.SequenceNumber >= query.FromSequence && (query.State is null || m.State == query.State))
            .OrderBy(m => m.Key.SequenceNumber).Take(query.Limit + 1).ToArray();
        return Task.FromResult(new MessagePage([.. rows.Take(query.Limit)], rows.ElementAtOrDefault(query.Limit)?.Key.SequenceNumber));
    }

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
    {
        Check(key.Entity, cancellationToken);
        return Task.FromResult(Messages.SingleOrDefault(m => m.Summary.Key == key)
            ?? throw new ManagementException(ManagementError.NotFound, "Message no longer available."));
    }

    private void Check(EntityId? target, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Failure is { } error)
        {
            throw new ManagementException(error, "Simulated broker failure.");
        }

        if (target is not null && !Entities.Any(e => e.Id == target))
        {
            throw new ManagementException(ManagementError.StaleTarget, "Target changed. Refresh the entity list.");
        }
    }
}
