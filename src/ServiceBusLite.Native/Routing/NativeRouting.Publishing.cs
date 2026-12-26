using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transport;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Routing;

internal sealed partial class NativeRouting
{
    /// <summary>
    /// Routes one wire message or Service Bus batch to a topic. Transport calls this
    /// after resolving an entity to a topic binding; errors use AMQP conditions.
    /// </summary>
    internal long[] Publish(string topicName, ReadOnlyMemory<byte> encoded, uint messageFormat = AmqpMessageCodec.MessageFormat)
    {
        IReadOnlyList<BrokerMessage> messages = AmqpMessageCodec.DecodeSend(encoded, messageFormat);
        return Publish(topicName, messages);
    }

    internal long[] Publish(string topicName, BrokerMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return Publish(topicName, [message]);
    }

    internal long[] Publish(string topicName, IReadOnlyList<BrokerMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        return GetTopicForPublish(topicName).Publisher.Publish(messages);
    }

    internal long[] Publish(string topicName, AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        byte[] encoded = ReadEncodedMessage(message);
        uint format = message.MessageFormat ?? AmqpMessageCodec.MessageFormat;
        return Publish(topicName, encoded, format);
    }

    internal IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>
        PrepareTransactionalSend(string topicName, ReadOnlyMemory<byte> encoded, uint messageFormat = AmqpMessageCodec.MessageFormat)
    {
        IReadOnlyList<BrokerMessage> messages = AmqpMessageCodec.DecodeSend(encoded, messageFormat);
        return PrepareTransactionalSend(topicName, messages);
    }

    internal IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>
        PrepareTransactionalSend(string topicName, BrokerMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return PrepareTransactionalSend(topicName, [message]);
    }

    internal IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>
        PrepareTransactionalSend(string topicName, IReadOnlyList<BrokerMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        return GetTopicForPublish(topicName).Publisher.PrepareTransactionalSend(messages);
    }

    /// <summary>
    /// Commits a batch returned by <see cref="PrepareTransactionalSend(string, IReadOnlyList{BrokerMessage})"/>
    /// after the transaction owner validated and locked the forwarding closure.
    /// </summary>
    internal static long[] EnqueuePreparedSend(
        IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> batch)
    {
        ArgumentNullException.ThrowIfNull(batch);
        return MessageQueue.EnqueueBatch(batch);
    }

    internal Error? ValidateTransactionalSend(string topicName)
    {
        if (!TryGetTopic(topicName, out NativeTopicRuntime runtime))
        {
            return new Error
            {
                Condition = AmqpErrorCode.NotFound,
                Description = $"The messaging entity '{topicName}' could not be found."
            };
        }

        return runtime.Publisher.ValidateTransactionalSend();
    }

    internal bool IsTopicBinding(NativeEntityBinding binding, out NativeTopicRuntime runtime)
    {
        ArgumentNullException.ThrowIfNull(binding);
        if (TryGetTopic(binding.EntityName, out runtime) &&
            ReferenceEquals(runtime.Scheduled, binding.RootQueue))
        {
            return true;
        }

        runtime = null!;
        return false;
    }

    private NativeTopicRuntime GetTopicForPublish(string topicName)
    {
        if (!TryGetTopic(topicName, out NativeTopicRuntime runtime))
        {
            throw NotFoundException(topicName);
        }

        return runtime;
    }

    private static byte[] ReadEncodedMessage(AmqpMessage message)
    {
        try
        {
            var stream = message.ToStream();
            long position = stream.Position;
            try
            {
                stream.Position = 0;
                using var copy = new MemoryStream();
                stream.CopyTo(copy);
                if (copy.Length > AmqpMessageCodec.MaxMessageSize)
                {
                    throw new AmqpException(AmqpErrorCode.MessageSizeExceeded, "Encoded message exceeds 256 KiB.");
                }

                return copy.ToArray();
            }
            finally
            {
                stream.Position = position;
            }
        }
        catch (Exception exception) when (exception is InvalidOperationException or NotSupportedException or IOException)
        {
            try
            {
                return AmqpMessageCodec.Encode(message);
            }
            catch (InvalidDataException)
            {
                throw new AmqpException(AmqpErrorCode.MessageSizeExceeded, "Encoded message exceeds 256 KiB.");
            }
        }
    }
}
