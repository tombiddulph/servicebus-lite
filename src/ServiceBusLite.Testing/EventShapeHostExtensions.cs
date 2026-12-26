namespace ServiceBusLite.Testing;

/// <summary>
/// Explicit, opt-in extension methods for collecting synthetic JSON event shapes from a
/// <see cref="ServiceBusLiteHost"/> without consuming or locking messages.
/// </summary>
public static class EventShapeHostExtensions
{
    /// <summary>
    /// Collects an opt-in JSON event shape summary from the messages currently present in
    /// <paramref name="entity"/> (non-consuming). Requires <see cref="EventShapeOptions.Enabled"/>
    /// to be <see langword="true"/> and <paramref name="entity"/> to match
    /// <see cref="EventShapeOptions.EntityPath"/> (by exact path or topic name).
    /// </summary>
    public static EventShapeSummary CollectEventShape(
        this ServiceBusLiteHost host,
        TestEntity entity,
        EventShapeOptions options,
        TestSubQueue subQueue = TestSubQueue.Main)
    {
        ArgumentNullException.ThrowIfNull(host);
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(entity.Path))
        {
            throw new ArgumentException("An entity path is required.", nameof(entity));
        }

        var collector = new EventShapeCollector(options);
        ValidateEntityScope(entity, collector.EntityPath);

        IReadOnlyList<InspectedMessage> messages = host.GetMessages(entity, subQueue);
        collector.ObserveRange(messages);
        return collector.BuildSummary();
    }

    /// <summary>
    /// Collects an opt-in JSON event shape summary from a topic subscription on
    /// <paramref name="host"/> (non-consuming).
    /// </summary>
    public static EventShapeSummary CollectEventShape(
        this ServiceBusLiteHost host,
        string topic,
        string subscription,
        EventShapeOptions options,
        TestSubQueue subQueue = TestSubQueue.Main) =>
        CollectEventShape(host, new TestEntity(topic, subscription), options, subQueue);

    /// <summary>
    /// Asynchronously collects an opt-in JSON event shape summary from <paramref name="entity"/>
    /// (non-consuming).
    /// </summary>
    public static async Task<EventShapeSummary> CollectEventShapeAsync(
        this ServiceBusLiteHost host,
        TestEntity entity,
        EventShapeOptions options,
        TestSubQueue subQueue = TestSubQueue.Main,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(host);
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(entity.Path))
        {
            throw new ArgumentException("An entity path is required.", nameof(entity));
        }

        cancellationToken.ThrowIfCancellationRequested();
        var collector = new EventShapeCollector(options);
        ValidateEntityScope(entity, collector.EntityPath);

        IReadOnlyList<InspectedMessage> messages = await host
            .GetMessagesAsync(entity, subQueue, cancellationToken)
            .ConfigureAwait(false);
        collector.ObserveRange(messages);
        return collector.BuildSummary();
    }

    /// <summary>
    /// Asynchronously collects an opt-in JSON event shape summary from a topic subscription on
    /// <paramref name="host"/> (non-consuming).
    /// </summary>
    public static Task<EventShapeSummary> CollectEventShapeAsync(
        this ServiceBusLiteHost host,
        string topic,
        string subscription,
        EventShapeOptions options,
        TestSubQueue subQueue = TestSubQueue.Main,
        CancellationToken cancellationToken = default) =>
        CollectEventShapeAsync(host, new TestEntity(topic, subscription), options, subQueue, cancellationToken);

    private static void ValidateEntityScope(TestEntity entity, string configuredEntityPath)
    {
        bool exactMatch = string.Equals(entity.Path, configuredEntityPath, StringComparison.OrdinalIgnoreCase);
        bool topicMatch = entity.Topic is not null &&
            string.Equals(entity.Topic, configuredEntityPath, StringComparison.OrdinalIgnoreCase);
        if (!exactMatch && !topicMatch)
        {
            throw new InvalidOperationException(
                $"Entity '{entity.Path}' does not match configured EventShapeOptions.EntityPath '{configuredEntityPath}'.");
        }
    }
}
