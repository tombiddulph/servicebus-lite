namespace ServiceBusLite.IsolatedReset;

/// <summary>Endpoints and private storage owned by one fixture generation.</summary>
public sealed record IsolatedGenerationInfo(
    string GenerationId,
    int AmqpPort,
    int AdminPort,
    string DatabasePath,
    string GenerationDirectory,
    string OwnershipManifestPath,
    string AmqpConnectionString,
    string AdminConnectionString);

internal sealed record OwnershipManifest(
    int Schema,
    string OwnerToken,
    string GenerationId,
    int ProcessId,
    DateTime ProcessStartUtc,
    int AmqpPort,
    int AdminPort,
    string DatabasePath,
    string RootDirectory,
    string? ConfigSha256);

internal sealed record RootOwnerRecord(
    int Schema,
    string OwnerToken,
    int ProcessId,
    DateTime CreatedUtc,
    string RootDirectory);

internal sealed record RootCurrentRecord(
    int Schema,
    string OwnerToken,
    string GenerationId,
    DateTime UpdatedUtc);
