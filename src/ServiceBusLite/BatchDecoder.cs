
using Amqp;
using Amqp.Framing;

namespace ServiceBusLite;
internal static class BatchDecoder
{
    private const uint BatchedMessageFormat = 0x80013700;

    internal static bool IsBatch(Message message) => message.Format == BatchedMessageFormat;

    public static IReadOnlyList<Message> Decode(Message message)
    {
        if (!IsBatch(message))
        {
            return [message];
        }

        IEnumerable<Data> sections = message.Body switch
        {
            IEnumerable<Data> data => data,
            byte[] single => [new Data { Binary = single }],
            _ => throw new InvalidDataException("The AMQP batch body must contain data sections.")
        };

        var messages = new List<Message>();
        foreach (var section in sections)
        {
            var encoded = section.Binary;
            if (encoded is null || encoded.Length == 0)
            {
                throw new InvalidDataException("The AMQP batch contains an empty message.");
            }

            var buffer = new ByteBuffer(encoded, 0, encoded.Length, encoded.Length);
            try
            {
                var decoded = Message.Decode(buffer);
                if (decoded is null || buffer.Length != 0)
                {
                    throw new InvalidDataException("The AMQP batch contains a malformed message.");
                }

                messages.Add(decoded);
            }
            catch (Exception exception) when (exception is AmqpException or ArgumentException or InvalidOperationException or IndexOutOfRangeException or IOException or InvalidCastException or OverflowException or FormatException)
            {
                throw new InvalidDataException("The AMQP batch contains a malformed message.", exception);
            }
        }

        if (messages.Count == 0)
        {
            throw new InvalidDataException("The AMQP batch must contain at least one message.");
        }

        return messages;
    }
}
