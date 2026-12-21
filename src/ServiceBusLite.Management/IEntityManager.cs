namespace ServiceBusLite.Management;

public interface IEntityManager
{
    Task<EntitySnapshot> GetAsync(EntityTarget target, CancellationToken cancellationToken);
    Task<EntitySnapshot> CreateAsync(CreateEntity request, CancellationToken cancellationToken);
    Task<EntitySnapshot> UpdateAsync(UpdateEntity request, CancellationToken cancellationToken);
    Task DeleteAsync(DeleteEntity request, CancellationToken cancellationToken);
}

public sealed record EntityTarget(EntityKind Kind, string Name, string? Topic = null);

/// <summary>Version changes on edits, recreation and restart. Subscription reads include rules for deletion review.</summary>
public sealed record EntitySnapshot(EntityTarget Target, EntitySettings Settings, bool ConfigurationOwned, string Version,
    IReadOnlyList<RuleDefinition>? Rules = null);

/// <summary>Subscription creation requires the parent topic's current version.</summary>
public sealed record CreateEntity(EntityTarget Target, EntitySettings? Settings = null, string? ParentVersion = null);

/// <summary>Null settings fields leave the corresponding stored values unchanged.</summary>
public sealed record UpdateEntity(EntityTarget Target, string Version, EntitySettings Settings);

/// <summary>Confirmation must exactly match the entity's stored name.</summary>
public sealed record DeleteEntity(EntityTarget Target, string Version, string Confirmation);
