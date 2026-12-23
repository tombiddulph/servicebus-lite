using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class BatchTests
{
    [Fact]
    public void Decodes_batch_in_order_with_owned_inner_payloads()
    {
        byte[] first = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "first", FieldMask = 0x1 },
            ApplicationProperties = new Dictionary<string, object?> { ["index"] = 1, ["binary"] = new byte[] { 1, 2 } },
            Body = AmqpBody.FromData(["one"u8.ToArray()]),
        });
        byte[] second = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = 2ul, FieldMask = 0x1 },
            ApplicationProperties = new Dictionary<string, object?> { ["index"] = 2 },
            Body = AmqpBody.FromData(["two"u8.ToArray()]),
        });
        byte[] batch = BuildBatch(first, second);

        IReadOnlyList<Message> decoded = AmqpMessageCodec.Decode(batch, AmqpMessageCodec.BatchedMessageFormat);
        Assert.Equal(2, decoded.Count);
        Assert.Equal(first, decoded[0].Payload);
        Assert.Equal(second, decoded[1].Payload);
        Assert.Equal("first", decoded[0].MessageId);
        Assert.Equal("2", decoded[1].MessageId);
        Assert.Equal(1, decoded[0].UserProperties["index"]);
        Assert.Equal(2, decoded[1].UserProperties["index"]);
        Assert.Equal(new byte[] { 1, 2 }, Assert.IsType<byte[]>(decoded[0].UserProperties["binary"]));

        Assert.Equal(first, AmqpMessageCodec.DecodeEnvelope(decoded[0].Payload).RawBytes.ToArray());
        Assert.Equal(second, AmqpMessageCodec.DecodeEnvelope(decoded[1].Payload).RawBytes.ToArray());
        Assert.NotEqual(decoded[0].UserProperties, decoded[1].UserProperties);
    }

    [Fact]
    public void Decodes_large_batch_with_mixed_payloads_within_limit()
    {
        byte[][] inner =
        [
            AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromData([new byte[100 * 1024]]) }),
            AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Properties = new AmqpProperties { MessageId = "second", FieldMask = 0x1 },
                Body = AmqpBody.FromData([new byte[100 * 1024]]),
            }),
        ];
        byte[] batch = BuildBatch(inner);
        Assert.True(batch.Length < AmqpMessageCodec.MaxMessageSize);

        IReadOnlyList<Message> decoded = AmqpMessageCodec.DecodeBatch(batch);
        Assert.Equal(2, decoded.Count);
        Assert.Equal("second", decoded[1].MessageId);
        Assert.Equal(inner[0], decoded[0].Payload);
        Assert.Equal(inner[1], decoded[1].Payload);
        Assert.Equal(batch.Length, decoded.Sum(message => message.Payload.Length) + (batch.Length - inner.Sum(item => item.Length)));
    }

    [Fact]
    public void Rejects_wrong_body_empty_and_malformed_batches_without_partial_results()
    {
        byte[] valueBody = AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromValue("not-a-batch") });
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(valueBody));

        byte[] noBody = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "none", FieldMask = 0x1 },
        });
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(noBody));

        byte[] emptySection = AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromData([[]]) });
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(emptySection));

        byte[] good = AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromValue("good") });
        byte[] malformed = [0x00, 0x53, 0x75, 0xa0, 0x05, 0x61];
        byte[] mixed = BuildBatch(good, malformed);
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(mixed));

        byte[] trailing = [.. good, 0x40];
        byte[] trailingBatch = BuildBatch(good, trailing);
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(trailingBatch));
    }

    [Fact]
    public void Message_format_selects_batch_decoding_without_sniffing_contents()
    {
        byte[] inner = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromValue("inner"),
        });
        byte[] batch = BuildBatch(inner);

        Message single = AmqpMessageCodec.DecodeSingle(batch);
        Assert.Equal(batch, single.Payload);
        Assert.Null(single.MessageId);
        Assert.Equal(AmqpBodyKind.Data, AmqpMessageCodec.DecodeEnvelope(single.Payload).Body.Kind);

        Message batched = Assert.Single(AmqpMessageCodec.DecodeBatch(batch));
        Assert.Equal(inner, batched.Payload);
    }

    [Fact]
    public void Rejects_unknown_message_formats()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent { Body = AmqpBody.FromValue("x") });
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.Decode(wire, 1));
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.Decode(wire, 0x80013701));
    }

    private static byte[] BuildBatch(params byte[][] messages)
    {
        var bytes = new List<byte>();
        foreach (byte[] message in messages)
        {
            bytes.Add(0x00);
            bytes.Add(0x53);
            bytes.Add(0x75);
            if (message.Length <= byte.MaxValue)
            {
                bytes.Add(0xa0);
                bytes.Add((byte)message.Length);
            }
            else
            {
                bytes.Add(0xb0);
                bytes.Add((byte)(message.Length >> 24));
                bytes.Add((byte)(message.Length >> 16));
                bytes.Add((byte)(message.Length >> 8));
                bytes.Add((byte)message.Length);
            }

            bytes.AddRange(message);
        }

        return [.. bytes];
    }
}
