using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class DeliveryTests
{
    private static readonly DateTimeOffset Now = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);
    private static readonly AmqpSymbol SequenceKey = new("x-opt-sequence-number");

    [Fact]
    public void CreateDelivery_adds_header_annotations_expiry_and_tag_without_mutating_storage()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Ttl = 5000, Priority = 3, FieldMask = 0x06 },
            DeliveryAnnotations = new AmqpAnnotationCollection([new(new AmqpSymbol("x-opt-d"), 7L)]),
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-partition-key"), "partition"),
                new(new AmqpSymbol("x-opt-scheduled-enqueue-time"), Now.AddMinutes(1).UtcDateTime),
                new(new AmqpSymbol("x-opt-sequence-number"), 999L),
                new(new AmqpSymbol("x-opt-message-state"), 99),
            ]),
            Properties = new AmqpProperties
            {
                MessageId = "message-1",
                Subject = "subject",
                CorrelationId = 42ul,
                AbsoluteExpiryTime = Now.AddHours(1).UtcDateTime,
                FieldMask = 0x23,
            },
            ApplicationProperties = new Dictionary<string, object?>
            {
                ["existing"] = new byte[] { 1, 2 },
                ["DeadLetterReason"] = "stale",
            },
            Body = AmqpBody.FromData(["payload"u8.ToArray()]),
            Footer = new AmqpAnnotationCollection([new(new AmqpSymbol("x-opt-f"), "end")]),
        });
        byte[] snapshot = [.. wire];
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromMinutes(10),
            LockDuration = TimeSpan.FromMinutes(1),
        }, new FixedTimeProvider(Now));
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
        ReceivedMessage received = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(Now, received.EnqueuedTime);
        Assert.Equal(Now.AddSeconds(5), received.ExpiresAt);
        Assert.Equal(Now.AddMinutes(1), received.LockedUntil);
        Assert.Equal(1, received.DeliveryCount);

        using AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(received);
        delivery.Deserialize(SectionFlag.All);
        Assert.Equal(0u, delivery.Header.DeliveryCount);
        Assert.Equal(received.SequenceNumber, delivery.MessageAnnotations.Map[new MapKey(SequenceKey)]);
        Assert.Equal(received.ExpiresAt!.Value.UtcDateTime, delivery.Properties.AbsoluteExpiryTime);
        byte[] deliveryBytes = AmqpMessageCodec.Encode(delivery);
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(deliveryBytes);

        Assert.Equal(0u, view.Header!.DeliveryCount);
        Assert.Equal(5000u, view.Header.Ttl);
        Assert.Equal((byte)3, view.Header.Priority);
        Assert.Equal(received.SequenceNumber, view.MessageAnnotations!["x-opt-sequence-number"]);
        Assert.Equal(received.EnqueuedTime.UtcDateTime, view.MessageAnnotations["x-opt-enqueued-time"]);
        Assert.Equal(received.LockedUntil!.Value.UtcDateTime, view.MessageAnnotations["x-opt-locked-until"]);
        Assert.Equal(0, view.MessageAnnotations["x-opt-message-state"]);
        Assert.Equal("partition", view.MessageAnnotations["x-opt-partition-key"]);
        Assert.Equal(Now.AddMinutes(1).UtcDateTime, view.MessageAnnotations["x-opt-scheduled-enqueue-time"]);
        Assert.Equal(received.ExpiresAt!.Value.UtcDateTime, view.Properties!.AbsoluteExpiryTime);
        Assert.Equal("message-1", view.MessageId);
        Assert.Equal("subject", view.Subject);
        Assert.Equal(42ul, view.CorrelationId);

        Assert.Equal("x-opt-d", view.DeliveryAnnotations!.Entries[0].Key!.ToString());
        Assert.Equal("end", view.Footer!["x-opt-f"]);
        Assert.Equal("payload"u8.ToArray(), view.Body.DataBytes.ToArray());
        Assert.Equal(new byte[] { 1, 2 }, Assert.IsType<byte[]>(view.ApplicationProperties!["existing"]));
        Assert.Equal("stale", view.ApplicationProperties["DeadLetterReason"]);
        Assert.Equal(Convert.FromHexString(received.LockToken!), delivery.DeliveryTag.ToArray());

        delivery.Dispose();
        Assert.Equal(snapshot, wire);
        Assert.Equal(snapshot, received.Payload);
        Assert.False(AmqpMessageCodec.DecodeEnvelope(received.Payload).ApplicationProperties!
            .ContainsKey("DeadLetterErrorDescription"));
    }

    [Fact]
    public void Peek_only_sets_expiry_when_the_stored_message_has_an_explicit_ttl()
    {
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromMinutes(10),
        }, new FixedTimeProvider(Now));
        byte[] defaultTtlWire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "default-ttl", FieldMask = 0x1 },
            Body = AmqpBody.FromValue("default"),
        });
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(defaultTtlWire));
        ReceivedMessage defaultReceived = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(Now.AddMinutes(10), defaultReceived.ExpiresAt);

        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(defaultReceived))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(defaultReceived.ExpiresAt!.Value.UtcDateTime, view.Properties!.AbsoluteExpiryTime);
        }

        using (AmqpMessage peek = AmqpMessageCodec.CreateDelivery(defaultReceived, peek: true))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(peek));
            Assert.Null(view.Properties!.AbsoluteExpiryTime);
        }

        byte[] explicitTtlWire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Ttl = 5000, FieldMask = 0x04 },
            Properties = new AmqpProperties { MessageId = "explicit-ttl", FieldMask = 0x1 },
            Body = AmqpBody.FromValue("explicit"),
        });
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(explicitTtlWire));
        ReceivedMessage explicitReceived = queue.Receive(ReceiveMode.PeekLock)!;
        using AmqpMessage explicitPeek = AmqpMessageCodec.CreateDelivery(explicitReceived, peek: true);
        AmqpEnvelope explicitView = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(explicitPeek));
        Assert.Equal(explicitReceived.ExpiresAt!.Value.UtcDateTime, explicitView.Properties!.AbsoluteExpiryTime);
    }

    [Fact]
    public void Dead_letter_creation_adds_dlq_properties_while_stored_bytes_stay_unchanged()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "dead", FieldMask = 0x1 },
            ApplicationProperties = new Dictionary<string, object?> { ["existing"] = "value" },
            Body = AmqpBody.FromData(["body"u8.ToArray()]),
        });
        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedTimeProvider(Now));
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
        ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, queue.DeadLetter(locked.LockToken!, "rejected", "bad order"));

        ReceivedMessage dead = queue.DeadLetterQueue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("rejected", dead.DeadLetterReason);
        Assert.Equal("bad order", dead.DeadLetterDescription);
        Assert.Equal(1, dead.DeliveryCount);
        Assert.False(AmqpMessageCodec.DecodeEnvelope(dead.Payload).ApplicationProperties!
            .ContainsKey("DeadLetterReason"));

        using AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(dead);
        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
        Assert.Equal("rejected", view.ApplicationProperties![AmqpMessageCodec.DeadLetterReasonProperty]);
        Assert.Equal("bad order", view.ApplicationProperties[AmqpMessageCodec.DeadLetterErrorDescriptionProperty]);
        Assert.Equal("value", view.ApplicationProperties["existing"]);
        Assert.True(view.TryGetDeadLetterInfo(out string? reason, out string? description));
        Assert.Equal("rejected", reason);
        Assert.Equal("bad order", description);
        Assert.Equal(0u, view.Header!.DeliveryCount);
        Assert.Equal(dead.SequenceNumber, view.MessageAnnotations!["x-opt-sequence-number"]);
        Assert.Equal(Convert.FromHexString(dead.LockToken!), delivery.DeliveryTag.ToArray());
    }

    [Fact]
    public void Receive_and_delete_delivery_gets_a_random_non_empty_tag_and_annotations()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = "rad", FieldMask = 0x1 },
            Body = AmqpBody.FromValue("value"),
        });
        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedTimeProvider(Now));
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
        ReceivedMessage received = queue.Receive(ReceiveMode.ReceiveAndDelete)!;
        Assert.Null(received.LockToken);

        using AmqpMessage first = AmqpMessageCodec.CreateDelivery(received);
        using AmqpMessage second = AmqpMessageCodec.CreateDelivery(received);
        Assert.Equal(16, first.DeliveryTag.Count);
        Assert.Equal(16, second.DeliveryTag.Count);
        Assert.False(first.DeliveryTag.AsSpan().SequenceEqual(second.DeliveryTag));

        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(first));
        Assert.Equal(received.SequenceNumber, view.MessageAnnotations!["x-opt-sequence-number"]);
        Assert.Equal(received.EnqueuedTime.UtcDateTime, view.MessageAnnotations["x-opt-enqueued-time"]);
        Assert.False(view.MessageAnnotations.ContainsKey("x-opt-locked-until"));
        Assert.Equal(0, view.MessageAnnotations["x-opt-message-state"]);
        Assert.Null(view.Properties!.AbsoluteExpiryTime);
        Assert.Equal("rad", view.MessageId);
    }

    [Fact]
    public void CreateDelivery_emits_int32_message_state_and_strips_stale_annotation()
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-message-state"), 2),
                new(new AmqpSymbol("x-opt-partition-key"), "p1"),
            ]),
            Properties = new AmqpProperties { MessageId = "state-test", FieldMask = 0x1 },
            Body = AmqpBody.FromValue("body"),
        });

        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedTimeProvider(Now));
        long activeSeq = queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
        long deferredSeq = queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));

        ReceivedMessage activePeek = queue.Peek(1, activeSeq)[0];
        Assert.Equal(MessageState.Active, activePeek.State);
        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(activePeek, peek: true))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(0, Assert.IsType<int>(view.MessageAnnotations!["x-opt-message-state"]));
            Assert.Equal("p1", view.MessageAnnotations["x-opt-partition-key"]);
            Assert.Single(view.MessageAnnotations.Entries, entry => entry.Key?.ToString() == "x-opt-message-state");
        }

        ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(activeSeq, locked.SequenceNumber);
        Assert.Equal(MessageState.Locked, locked.State);
        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(locked))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(0, Assert.IsType<int>(view.MessageAnnotations!["x-opt-message-state"]));
        }

        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(activePeek, peek: true, MessageState.Locked))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(0, Assert.IsType<int>(view.MessageAnnotations!["x-opt-message-state"]));
            Assert.False(view.MessageAnnotations.ContainsKey("x-opt-locked-until"));
        }

        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(activePeek, peek: true, MessageState.Deferred))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(1, Assert.IsType<int>(view.MessageAnnotations!["x-opt-message-state"]));
        }

        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(activePeek, peek: true, MessageState.Scheduled))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(2, Assert.IsType<int>(view.MessageAnnotations!["x-opt-message-state"]));
        }

        ReceivedMessage toDefer = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(deferredSeq, toDefer.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Defer(toDefer.LockToken!));

        ReceivedMessage retrievedDeferred = queue.RetrieveDeferred(deferredSeq, ReceiveMode.PeekLock)!;
        Assert.Equal(MessageState.Locked, retrievedDeferred.State);
        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(retrievedDeferred, peek: false, MessageState.Deferred))
        {
            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(delivery));
            Assert.Equal(1, Assert.IsType<int>(view.MessageAnnotations!["x-opt-message-state"]));
        }
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
