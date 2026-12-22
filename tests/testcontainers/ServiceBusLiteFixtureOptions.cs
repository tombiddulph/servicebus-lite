namespace ServiceBusLite.Testcontainers;

public enum ServiceBusLiteStorage
{
    InMemory,
    Sqlite
}

/// <summary>Options for a locally owned ServiceBus Lite test container.</summary>
public sealed record ServiceBusLiteFixtureOptions
{
    public const string DefaultImageName = "servicebus-lite:local";

    /// <summary>Image to run. Defaults to SERVICEBUSLITE_TEST_IMAGE or servicebus-lite:local.</summary>
    public string Image { get; init; } =
        Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE") is { Length: > 0 } image
            ? image
            : DefaultImageName;

    /// <summary>Optional Config.json mounted read-only at /app/Config.json.</summary>
    public string? ConfigPath { get; init; }

    /// <summary>Private in-memory storage is the default; SQLite uses a fixture-owned volume.</summary>
    public ServiceBusLiteStorage Storage { get; init; } = ServiceBusLiteStorage.InMemory;

    public TimeSpan StartupTimeout { get; init; } = TimeSpan.FromSeconds(30);
}
