using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Native.Routing;

internal static class QueueSendValidation
{
    internal static string? SchedulingError(MessageQueue queue) =>
        string.IsNullOrEmpty(queue.Options.ForwardTo)
            ? null
            : "Scheduling messages on a forwarding queue is not supported.";

    internal static DateTimeOffset? EffectiveSchedule(MessageQueue queue, Broker.Message message)
    {
        var envelope = AmqpMessageCodec.DecodeEnvelope(message.PayloadMemory);
        var requested = NativeTopicPublisher.ScheduledEnqueueTime(envelope);
        var due = MessageQueue.EffectiveSchedule(requested, queue.Clock.GetUtcNow());
        if (due.HasValue && SchedulingError(queue) is { } error)
        {
            throw new AmqpException(AmqpErrorCode.NotAllowed, error);
        }

        return due;
    }
}
