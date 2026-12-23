using System.Threading.Channels;
using MassTransit;

namespace MassTransitProbe;

public sealed record QueueMessage(string Text);

public sealed record PublishMessage(string Region, int Amount);

public sealed record QueryMessage(string Key);

public sealed record QueryResponse(string Value);

public sealed record RetryMessage(string Text);

public sealed record FailMessage(string Text);

public sealed record BlockerEvent(string Value);

public sealed class QueueConsumer : IConsumer<QueueMessage>
{
    public static Channel<QueueMessage> Received { get; } = Channel.CreateUnbounded<QueueMessage>();

    public Task Consume(ConsumeContext<QueueMessage> context) =>
        Received.Writer.WriteAsync(context.Message).AsTask();
}

public sealed class PublishConsumer : IConsumer<PublishMessage>
{
    public static Channel<PublishMessage> Received { get; } = Channel.CreateUnbounded<PublishMessage>();

    public Task Consume(ConsumeContext<PublishMessage> context) =>
        Received.Writer.WriteAsync(context.Message).AsTask();
}

public sealed class QueryConsumer : IConsumer<QueryMessage>
{
    public async Task Consume(ConsumeContext<QueryMessage> context) =>
        await context.RespondAsync(new QueryResponse("reply-" + context.Message.Key));
}

public sealed class RetryConsumer : IConsumer<RetryMessage>
{
    private static int _attempts;

    public static Channel<RetryMessage> Received { get; } = Channel.CreateUnbounded<RetryMessage>();

    public static int Attempts => Volatile.Read(ref _attempts);

    public static void Reset() => Interlocked.Exchange(ref _attempts, 0);

    public Task Consume(ConsumeContext<RetryMessage> context)
    {
        var attempt = Interlocked.Increment(ref _attempts);
        if (attempt < 3)
        {
            throw new InvalidOperationException($"transient failure {attempt}");
        }

        return Received.Writer.WriteAsync(context.Message).AsTask();
    }
}

public sealed class FailConsumer : IConsumer<FailMessage>
{
    private static int _attempts;

    public static int Attempts => Volatile.Read(ref _attempts);

    public static void Reset() => Interlocked.Exchange(ref _attempts, 0);

    public Task Consume(ConsumeContext<FailMessage> context)
    {
        Interlocked.Increment(ref _attempts);
        throw new InvalidOperationException("permanent failure");
    }
}

public sealed class BlockerEventConsumer : IConsumer<BlockerEvent>
{
    public Task Consume(ConsumeContext<BlockerEvent> context) => Task.CompletedTask;
}
