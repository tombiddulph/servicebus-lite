using Xunit;

namespace ServiceBusLite.Native.Tests;

[CollectionDefinition("native-telemetry", DisableParallelization = true)]
public sealed class NativeTelemetryCollectionDefinition;

internal sealed class MetricsClock : TimeProvider
{
    private long _seconds;

    internal void Advance(int seconds) => _seconds += seconds;

    public override long TimestampFrequency => 1;

    public override long GetTimestamp() => _seconds;

    public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddSeconds(_seconds);
}
