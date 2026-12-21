using ServiceBusLite.Diagnostics;

namespace ServiceBusLite.Conformance;

/// <summary>Standalone diagnostics screen fixtures; no broker or message history needed.</summary>
public static class AmqpSnapshotExamples
{
    private static readonly DateTimeOffset Started = new(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset Last = Started.AddMinutes(1);

    public static AmqpSnapshot Empty => new([], [], [], false);

    public static AmqpSnapshot Orders => new(
        [new(1, "BCA2EF74981425AE", "127.0.0.1:50123", Started, Last)],
        [new(2, 1, Started, Last), new(3, 1, Started, Last)],
        [
            new(4, 2, "Sender", "ORDERS", Started, Last, 2),
            new(5, 3, "Receiver", "ORDERS", Started, Started.AddSeconds(5), 1),
            new(6, 3, "Receiver", "ORDERS", Started, Last, 1)
        ], false);
}
