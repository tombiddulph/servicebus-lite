using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class RewriteTests
{
    [Fact]
    public void Rewrite_replaces_only_application_properties_and_preserves_other_section_bytes()
    {
        byte[] original = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Ttl = 5000, DeliveryCount = 2, FieldMask = 0x14 },
            DeliveryAnnotations = new AmqpAnnotationCollection([new(new AmqpSymbol("d"), 1L)]),
            MessageAnnotations = new AmqpAnnotationCollection([new(new AmqpSymbol("m"), "value")]),
            Properties = new AmqpProperties { MessageId = "id", Subject = "subject", FieldMask = 0x9 },
            ApplicationProperties = new Dictionary<string, object?>
            {
                ["keep"] = new AmqpDecimal([0x25, 0x00, 0x00, 0x65]),
                ["binary"] = new byte[] { 3, 4 },
                ["described"] = new DescribedType(new AmqpSymbol("kind"), 9L),
            },
            Body = AmqpBody.FromData([[1, 2, 3], [4]]),
            Footer = new AmqpAnnotationCollection([new(new AmqpSymbol("f"), true)]),
        });
        byte[] originalSnapshot = [.. original];
        var replacement = new Dictionary<string, object?>
        {
            ["new"] = "value",
            ["binary"] = new byte[] { 8, 9 },
            ["decimal"] = new AmqpDecimal([0x25, 0x00, 0x00, 0x65]),
            ["null"] = null,
        };

        byte[] rewritten = AmqpMessageCodec.RewriteApplicationProperties(original, replacement);
        Assert.Equal(originalSnapshot, original);

        AmqpEnvelope before = AmqpMessageCodec.DecodeEnvelope(original);
        AmqpEnvelope after = AmqpMessageCodec.DecodeEnvelope(rewritten);
        Assert.Equal(NonApplicationSections(before), NonApplicationSections(after));
        Assert.Equal(AmqpBodyKind.Data, after.Body.Kind);
        Assert.Equal([1, 2, 3], after.Body.DataSections[0]);
        Assert.Equal([4], after.Body.DataSections[1]);
        Assert.Equal("value", after.ApplicationProperties!["new"]);
        Assert.Equal(new byte[] { 8, 9 }, Assert.IsType<byte[]>(after.ApplicationProperties["binary"]));
        Assert.Equal(32, Assert.IsType<AmqpDecimal>(after.ApplicationProperties["decimal"]).Width);
        Assert.Null(after.ApplicationProperties["null"]);
        Assert.False(after.ApplicationProperties.ContainsKey("keep"));

        byte[] removed = AmqpMessageCodec.RewriteApplicationProperties(original, new Dictionary<string, object?>());
        AmqpEnvelope noProperties = AmqpMessageCodec.DecodeEnvelope(removed);
        Assert.False(noProperties.HasApplicationProperties);
        Assert.Equal(NonApplicationSections(before), NonApplicationSections(noProperties));
    }

    [Fact]
    public void Rewrite_can_add_application_properties_to_a_message_without_any()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Ttl = 1000, FieldMask = 0x04 },
            Properties = new AmqpProperties { MessageId = "plain", FieldMask = 0x1 },
            Body = AmqpBody.FromData(["body"u8.ToArray()]),
        });
        byte[] rewritten = AmqpMessageCodec.RewriteApplicationProperties(
            wire,
            new Dictionary<string, object?> { ["added"] = "value" });
        AmqpEnvelope before = AmqpMessageCodec.DecodeEnvelope(wire);
        AmqpEnvelope after = AmqpMessageCodec.DecodeEnvelope(rewritten);
        Assert.Equal(NonApplicationSections(before), NonApplicationSections(after));
        Assert.Equal("value", after.ApplicationProperties!["added"]);
        Assert.Equal("plain", after.MessageId);
    }

    [Fact]
    public void Rewriting_a_broker_message_keeps_source_and_sibling_properties_isolated()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            ApplicationProperties = new Dictionary<string, object?> { ["original"] = new byte[] { 1, 2 } },
            Body = AmqpBody.FromValue("body"),
        });
        Message decoded = AmqpMessageCodec.DecodeSingle(wire);
        var sourceProperty = Assert.IsType<byte[]>(decoded.UserProperties["original"]);

        var replacement = new Dictionary<string, object?> { ["value"] = new byte[] { 5, 6 } };
        Message rewritten = AmqpMessageCodec.Rewrite(decoded, replacement);
        ((byte[])rewritten.UserProperties["value"]!)[0] = 99;
        ((byte[])replacement["value"]!)[0] = 88;

        Assert.Equal(new byte[] { 99, 6 }, Assert.IsType<byte[]>(rewritten.UserProperties["value"]));
        Assert.Equal(new byte[] { 88, 6 }, Assert.IsType<byte[]>(replacement["value"]));
        Assert.Equal(new byte[] { 5, 6 }, Assert.IsType<byte[]>(AmqpMessageCodec.DecodeSingle(rewritten.Payload).UserProperties["value"]));
        Assert.Equal(new byte[] { 1, 2 }, sourceProperty);
        Assert.Equal(wire, decoded.Payload);
        Assert.Equal("original", AmqpMessageCodec.DecodeEnvelope(decoded.Payload).ApplicationProperties!.Keys.Single());
        Assert.Equal("value", AmqpMessageCodec.DecodeEnvelope(rewritten.Payload).ApplicationProperties!.Keys.Single());
    }

    [Fact]
    public void Rewrite_rejects_output_larger_than_the_size_limit()
    {
        byte[] original = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromData([new byte[250 * 1024]]),
        });
        string huge = new('x', AmqpMessageCodec.MaxMessageSize);
        Assert.Throws<InvalidDataException>(() =>
            AmqpMessageCodec.RewriteApplicationProperties(original, new Dictionary<string, object?> { ["huge"] = huge }));
    }

    private static byte[][] NonApplicationSections(AmqpEnvelope envelope)
    {
        var sections = new List<byte[]>();
        foreach (AmqpSectionSpan section in envelope.Sections)
        {
            if (section.Kind != AmqpSectionKind.ApplicationProperties)
            {
                sections.Add(envelope.GetSectionBytes(section).ToArray());
            }
        }

        return [.. sections];
    }
}
