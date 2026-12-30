namespace ServiceBusLite.Broker;

/// <summary>
/// Instance-scoped monotonic version counter tracking routing topology changes
/// for a broker or standalone queue without cross-broker static contention.
/// </summary>
public sealed class RoutingVersion
{
    private long _value;

    public long Value => Volatile.Read(ref _value);

    public long Bump() => Interlocked.Increment(ref _value);
}
