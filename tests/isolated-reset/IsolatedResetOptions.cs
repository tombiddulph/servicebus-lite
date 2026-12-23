namespace ServiceBusLite.IsolatedReset;

/// <summary>
/// Test-only configuration for a fixture-owned broker generation. Reset is disabled unless
/// <see cref="EnableReset"/> is explicitly set to <c>true</c> by the test fixture.
/// </summary>
public sealed class IsolatedResetOptions
{
    public bool EnableReset { get; init; }

    /// <summary>
    /// Optional private root directory. It must not exist and must not be a symlink or reparse
    /// point. The fixture creates it, owns it with an exclusive lock, and never adopts or deletes
    /// an existing directory or link.
    /// </summary>
    public string? RootDirectory { get; init; }

    /// <summary>Optional Config.json copied into every fresh generation.</summary>
    public string? ConfigPath { get; init; }

    /// <summary>Optional inline Config.json copied into every fresh generation.</summary>
    public string? ConfigJson { get; init; }

    /// <summary>Optional explicit servicebus-lite executable or ServiceBusLite.dll path.</summary>
    public string? BrokerExecutablePath { get; init; }

    public TimeSpan StartupTimeout { get; init; } = TimeSpan.FromSeconds(20);

    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(5);

    // Deterministic test seams. They are internal so the fixture surface stays test-only and small.
    internal Func<IsolatedResetFixture, CancellationToken, Task>? AfterStagingBeforeCommit { get; init; }

    internal Func<IsolatedResetFixture, CancellationToken, Task>? AfterOldStoppedBeforePublish { get; init; }

    internal void Validate()
    {
        if (ConfigPath is not null && ConfigJson is not null)
        {
            throw new ArgumentException("Set either ConfigPath or ConfigJson, not both.");
        }

        if (StartupTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(StartupTimeout));
        }

        if (ShutdownTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(ShutdownTimeout));
        }

        if (RootDirectory is not null)
        {
            if (string.IsNullOrWhiteSpace(RootDirectory))
            {
                throw new ArgumentException("RootDirectory cannot be blank.", nameof(RootDirectory));
            }

            var full = Path.GetFullPath(RootDirectory);
            if (string.Equals(full, Path.GetPathRoot(full), StringComparison.Ordinal))
            {
                throw new ArgumentException("RootDirectory cannot be a filesystem root.", nameof(RootDirectory));
            }
        }
    }
}
