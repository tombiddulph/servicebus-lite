using System.Buffers.Binary;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ValidationTests
{
    [Fact]
    public void Accepts_exact_256_kib_boundary_and_rejects_oversized_payloads()
    {
        int bodyLength = AmqpMessageCodec.MaxMessageSize - 8;
        byte[] boundary = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromData([new byte[bodyLength]]),
        });
        Assert.Equal(AmqpMessageCodec.MaxMessageSize, boundary.Length);
        Message decoded = AmqpMessageCodec.DecodeSingle(boundary);
        Assert.Equal(boundary.Length, decoded.Payload.Length);

        byte[] oversized = new byte[AmqpMessageCodec.MaxMessageSize + 1];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(oversized));
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(oversized));
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeEnvelope(oversized));
    }

    [Fact]
    public void Accepts_empty_single_message_as_an_absent_section_envelope()
    {
        Message message = AmqpMessageCodec.DecodeSingle(ReadOnlyMemory<byte>.Empty);
        Assert.Empty(message.Payload);
        Assert.Null(message.MessageId);
        Assert.Empty(message.UserProperties);
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(ReadOnlyMemory<byte>.Empty);
        Assert.Empty(view.RawBytes.ToArray());
        Assert.False(view.HasHeader);
        Assert.False(view.HasProperties);
        Assert.False(view.HasBody);
        Assert.Equal(AmqpBodyKind.None, view.Body.Kind);
    }

    [Fact]
    public void Rejects_empty_batch_inner_messages_truncated_trailing_and_unknown_section_payloads()
    {
        byte[][] malformed =
        [
            [0x00],
            [0x00, 0x53, 0x75],
            [0x00, 0x53, 0x75, 0xa0, 0x05, 0x61],
            [0x00, 0x53, 0x75, 0xa0, 0x01, 0x61, 0x40],
            [0x00, 0x53, 0x79, 0x40],
            [0x00, 0x53, 0x75, 0xa0, 0x01, 0x61, 0x00, 0x53, 0x73, 0x45],
            [0x00, 0x53, 0x70, 0x45, 0x00, 0x53, 0x70, 0x45],
            [0x00, 0x53, 0x74, 0xc1, 0x02, 0x01, 0x40],
            [0x00, 0x53, 0x74, 0xc1, 0x03, 0x00, 0x40],
            [0x00, 0x53, 0x74, 0xc0, 0x02, 0x01, 0x40],
            [0x00, 0x53, 0x77, 0xa0, 0x02, 0x61],
        ];

        foreach (byte[] payload in malformed)
        {
            Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(payload));
        }
    }

    [Fact]
    public void Rejects_invalid_field_types_and_application_property_keys()
    {
        // application-properties with a symbol key instead of a string key.
        byte[] symbolKey =
        [
            0x00, 0x53, 0x74, 0xc1, 0x05, 0x02, 0xa3, 0x01, 0x6b, 0x40,
        ];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(symbolKey));

        // properties message-id encoded as an int.
        byte[] intMessageId =
        [
            0x00, 0x53, 0x73, 0xc0, 0x03, 0x01, 0x54, 0x2a,
        ];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(intMessageId));

        // properties content-type encoded as a string instead of a symbol.
        byte[] stringContentType =
        [
            0x00, 0x53, 0x73, 0xc0, 0x09, 0x07, 0x40, 0x40, 0x40, 0x40, 0x40,
            0x40, 0xa1, 0x00,
        ];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(stringContentType));
    }

    [Fact]
    public void Rejects_excessive_nesting_and_zero_width_array_expansion()
    {
        byte[] nested = [0x40];
        for (int index = 0; index < 65; index++)
        {
            byte[] container = [0xc0, (byte)(nested.Length + 1), 0x01, .. nested];
            nested = container;
        }

        byte[] deepMessage = [0x00, 0x53, 0x77, .. nested];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(deepMessage));

        // An array of boolean-true elements uses zero wire bytes per item. A large
        // count must be rejected without allocating that many elements.
        byte[] arrayBomb = new byte[14];
        arrayBomb[0] = 0x00;
        arrayBomb[1] = 0x53;
        arrayBomb[2] = 0x77;
        arrayBomb[3] = 0xf0;
        BinaryPrimitives.WriteUInt32BigEndian(arrayBomb.AsSpan(4, 4), 5);
        BinaryPrimitives.WriteUInt32BigEndian(arrayBomb.AsSpan(8, 4), 100_000);
        arrayBomb[12] = 0x41;
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSingle(arrayBomb));
    }

    [Fact]
    public void Accepts_null_section_values_and_preserves_absence_flags()
    {
        // Header section explicitly encoded as null, then a data section.
        byte[] message =
        [
            0x00, 0x53, 0x70, 0x40,
            0x00, 0x53, 0x75, 0xa0, 0x01, 0x61,
        ];
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(message);
        Assert.True(view.HasHeader);
        Assert.Null(view.Header!.Durable);
        Assert.False(view.Properties is not null);
        Assert.Equal("a", System.Text.Encoding.UTF8.GetString(view.Body.DataBytes.Span));
    }
}
