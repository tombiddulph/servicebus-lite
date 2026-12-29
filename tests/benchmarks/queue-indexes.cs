#:project ../../src/ServiceBusLite.Broker/ServiceBusLite.Broker.csproj
#:property PublishAot=false
#:property Nullable=enable

using System.Diagnostics;
using System.Reflection;
using ServiceBusLite.Broker;

Console.WriteLine("scenario pairs ms pairs/s bytes/pair peak post +2min +2days");
foreach (var count in new[] { 25_000, 50_000, 100_000 })
{
    Measure("disabled", count);
    Measure("unique", count);
}
Measure("reuse", 100_000);
Measure("absent", 100_000, settle: true);
Measure("day", 100_000, settle: true, ttl: TimeSpan.FromDays(1));
Measure("max", 100_000, settle: true, ttl: TimeSpan.MaxValue);
Measure("mixed", 100_000, settle: true, ttl: TimeSpan.FromDays(1), backlog: 10_000);

static void Measure(
    string name,
    int count,
    bool settle = false,
    TimeSpan? ttl = null,
    int backlog = 0
)
{
    Run(1_000);
    var samples = new[] { Run(count), Run(count), Run(count) };
    var median = samples.OrderBy(s => s.Ms).ElementAt(1);
    Console.WriteLine(
        $"{name} {count} {median.Ms:F2} {count * 1000 / median.Ms:F0} "
            + $"{median.Bytes / (double)count:F1} {median.Peak} {median.Post} {median.Minutes} {median.Days}"
    );

    (double Ms, long Bytes, int Peak, int Post, int Minutes, int Days) Run(int pairs)
    {
        var clock = new Clock();
        using var queue = new MessageQueue(
            "q",
            new QueueOptions
            {
                RequiresDuplicateDetection = name is "unique" or "reuse",
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(10),
            },
            clock
        );
        // Bind once so the same probe runs on the unmodified baseline.
        var heap = typeof(MessageQueue)
            .GetField("_deadlines", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(queue)!;
        var size = heap.GetType().GetProperty("Count")!.GetMethod!.CreateDelegate<Func<int>>(heap);
        var messages = Enumerable
            .Range(0, name == "reuse" ? 2000 : pairs)
            .Select(i => new Message
            {
                Payload = "x"u8.ToArray(),
                MessageId = $"m{i}",
                TimeToLive = ttl,
            })
            .ToArray();
        for (int i = 0; i < backlog; i++)
        {
            queue.Enqueue(messages[i % messages.Length]);
            if (i % 2 == 0)
            {
                queue.Receive(ReceiveMode.PeekLock);
            }
        }

        int peak = size();
        var start = GC.GetAllocatedBytesForCurrentThread();
        var watch = Stopwatch.StartNew();
        for (int i = 0; i < pairs; i++)
        {
            if (name == "reuse" && i % messages.Length == 0)
            {
                clock.Now += TimeSpan.FromSeconds(10);
            }
            if (queue.Enqueue(messages[i % messages.Length]) == 0)
            {
                throw new InvalidOperationException("Unexpected duplicate");
            }
            var delivery = queue.Receive(
                settle ? ReceiveMode.PeekLock : ReceiveMode.ReceiveAndDelete
            ) ?? throw new InvalidOperationException("Empty queue");
            peak = Math.Max(peak, size());
            if (settle && queue.Complete(delivery.LockToken!) != SettlementResult.Success)
            {
                throw new InvalidOperationException("Settlement failed");
            }
        }
        watch.Stop();
        var bytes = GC.GetAllocatedBytesForCurrentThread() - start;
        int post = size();
        if (
            queue.Count != backlog / 2
            || queue.Inspect(maxMessages: 0).Counts.Locked != backlog / 2
        )
        {
            throw new InvalidOperationException("Unexpected backlog");
        }
        clock.Now += TimeSpan.FromMinutes(2);
        _ = queue.Count;
        int minutes = size();
        clock.Now += TimeSpan.FromDays(2);
        _ = queue.Count;
        return (watch.Elapsed.TotalMilliseconds, bytes, peak, post, minutes, size());
    }
}

internal sealed class Clock : TimeProvider
{
    public DateTimeOffset Now = DateTimeOffset.UnixEpoch;

    public override DateTimeOffset GetUtcNow() => Now;
}
