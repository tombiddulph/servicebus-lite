using ServiceBusLite.Broker;

namespace ServiceBusLite.Tests;

/// <summary>Deterministic clock for exercising deadline boundaries.</summary>
internal sealed class FakeTimeProvider : TimeProvider
{
    private DateTimeOffset _now;

    public FakeTimeProvider(DateTimeOffset start)
    {
        _now = start;
        Start = start;
    }

    public DateTimeOffset Start { get; }

    public override DateTimeOffset GetUtcNow() => _now;

    public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;

    public void Advance(TimeSpan delta) => _now += delta;
}

internal static class MessageHelpers
{
    public static Message New(string? id = null, TimeSpan? ttl = null) => new()
    {
        Payload = "x"u8.ToArray(),
        MessageId = id,
        TimeToLive = ttl,
    };
}
