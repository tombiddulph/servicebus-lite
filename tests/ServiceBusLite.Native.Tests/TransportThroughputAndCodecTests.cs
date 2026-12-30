using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Native.Tests.QueueDeliveryClient;

namespace ServiceBusLite.Native.Tests;

public sealed class TransportThroughputAndCodecTests
{
    private static readonly DateTimeOffset Now = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData(0)]
    [InlineData(30)]
    [InlineData(100)]
    public void CreateDelivery_preserves_roundtrip_and_byte_fidelity_across_property_counts(int propertyCount)
    {
        Dictionary<string, object?>? appProps = propertyCount == 0
            ? null
            : BuildProperties(propertyCount);

        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Durable = true, Priority = 4, FirstAcquirer = false, FieldMask = 0x0B },
            DeliveryAnnotations = new AmqpAnnotationCollection([new(new AmqpSymbol("x-opt-custom-d"), "keep-d")]),
            Properties = new AmqpProperties
            {
                MessageId = $"msg-{propertyCount}",
                Subject = "subject-check",
                CorrelationId = 777ul,
                ContentType = new AmqpSymbol("application/json"),
                GroupId = "sess-1",
                FieldMask = 0x469,
            },
            ApplicationProperties = appProps,
            Body = AmqpBody.FromData(["payload-bytes"u8.ToArray()]),
            Footer = new AmqpAnnotationCollection([new(new AmqpSymbol("x-opt-footer"), 123L)]),
        });

        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedTimeProvider(Now));
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
        ReceivedMessage received = queue.Receive(ReceiveMode.PeekLock)!;

        using AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(received);
        byte[] deliveryBytes = AmqpMessageCodec.Encode(delivery);
        byte[] expectedBytes = BuildReferenceDeliveryBytes(received, peek: false, received.State, includeLockTokenAnnotation: false);
        Assert.Equal(expectedBytes, deliveryBytes);

        AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(deliveryBytes);
        Assert.True(view.Header!.Durable);
        Assert.Equal((byte)4, view.Header.Priority);
        Assert.False(view.Header.FirstAcquirer);
        Assert.Equal(0u, view.Header.DeliveryCount);
        Assert.Equal("keep-d", view.DeliveryAnnotations!["x-opt-custom-d"]);
        Assert.Equal(received.SequenceNumber, view.MessageAnnotations!["x-opt-sequence-number"]);
        Assert.Equal(received.EnqueuedTime.UtcDateTime, view.MessageAnnotations["x-opt-enqueued-time"]);
        Assert.Equal(received.LockedUntil!.Value.UtcDateTime, view.MessageAnnotations["x-opt-locked-until"]);
        Assert.Equal(0, view.MessageAnnotations["x-opt-message-state"]);
        Assert.Equal($"msg-{propertyCount}", view.MessageId);
        Assert.Equal(777ul, view.CorrelationId);
        Assert.Equal("payload-bytes"u8.ToArray(), view.Body.DataBytes.ToArray());
        Assert.Equal(123L, view.Footer!["x-opt-footer"]);

        if (propertyCount == 0)
        {
            Assert.Null(view.ApplicationProperties);
        }
        else
        {
            Assert.Equal(propertyCount, view.ApplicationProperties!.Count);
            Assert.Equal("val-0", view.ApplicationProperties["k0"]);
            Assert.Equal(propertyCount - 1, view.ApplicationProperties[$"k{propertyCount - 1}"]);
        }
    }

    [Fact]
    public void CreateDelivery_handles_ttl_expiry_lock_token_annotation_and_dead_letter_injection()
    {
        Dictionary<string, object?> appProps = BuildProperties(30);
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = new AmqpHeader { Ttl = 15_000, Priority = 2, FieldMask = 0x06 },
            DeliveryAnnotations = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-lock-token"), Guid.Empty),
                new(new AmqpSymbol("x-opt-keep"), "yes"),
            ]),
            MessageAnnotations = new AmqpAnnotationCollection(
            [
                new(new AmqpSymbol("x-opt-partition-key"), "pk-1"),
                new(new AmqpSymbol("x-opt-sequence-number"), 9999L),
            ]),
            Properties = new AmqpProperties
            {
                MessageId = "complex-1",
                Subject = "ttl-and-dlq",
                FieldMask = 0x09,
            },
            ApplicationProperties = appProps,
            Body = AmqpBody.FromValue("amqp-value-body"),
        });

        using var queue = new MessageQueue("orders", new QueueOptions
        {
            DefaultTimeToLive = TimeSpan.FromMinutes(5),
            LockDuration = TimeSpan.FromMinutes(1),
        }, new FixedTimeProvider(Now));
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
        ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;

        // 1. TTL + lock-token delivery annotation injection
        using (AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(
            locked, peek: false, locked.State, includeLockTokenAnnotation: true))
        {
            byte[] actual = AmqpMessageCodec.Encode(delivery);
            byte[] expected = BuildReferenceDeliveryBytes(locked, peek: false, locked.State, includeLockTokenAnnotation: true);
            Assert.Equal(expected, actual);

            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(actual);
            Assert.Equal(locked.ExpiresAt!.Value.UtcDateTime, view.Properties!.AbsoluteExpiryTime);
            Assert.Equal(locked.EnqueuedTime.UtcDateTime, view.Properties.CreationTime);
            Assert.Equal("yes", view.DeliveryAnnotations!["x-opt-keep"]);
            Assert.Equal(new Guid(Convert.FromHexString(locked.LockToken!)), view.DeliveryAnnotations["x-opt-lock-token"]);
            Assert.Equal("pk-1", view.MessageAnnotations!["x-opt-partition-key"]);
            Assert.Equal(locked.SequenceNumber, view.MessageAnnotations["x-opt-sequence-number"]);
            Assert.Equal(30, view.ApplicationProperties!.Count);
            Assert.Equal("amqp-value-body", view.Body.Value);
        }

        // 2. Dead-letter reason/description injection preserves all 30 existing properties
        Assert.Equal(SettlementResult.Success, queue.DeadLetter(locked.LockToken!, "MaxDeliveryCountExceeded", "too many tries"));
        ReceivedMessage dead = queue.DeadLetterQueue.Receive(ReceiveMode.PeekLock)!;
        using (AmqpMessage dlqDelivery = AmqpMessageCodec.CreateDelivery(dead))
        {
            byte[] actual = AmqpMessageCodec.Encode(dlqDelivery);
            byte[] expected = BuildReferenceDeliveryBytes(dead, peek: false, dead.State, includeLockTokenAnnotation: false);
            Assert.Equal(expected, actual);

            AmqpEnvelope view = AmqpMessageCodec.DecodeEnvelope(actual);
            Assert.Equal("MaxDeliveryCountExceeded", view.ApplicationProperties![AmqpMessageCodec.DeadLetterReasonProperty]);
            Assert.Equal("too many tries", view.ApplicationProperties[AmqpMessageCodec.DeadLetterErrorDescriptionProperty]);
            Assert.Equal(32, view.ApplicationProperties.Count);
            Assert.Equal("val-0", view.ApplicationProperties["k0"]);
        }
    }

    [Fact]
    public void DecodeSend_direct_application_properties_still_validates_non_string_keys_and_odd_counts()
    {
        // ApplicationProperties map with an integer key: 0x00 0x53 0x74 0xC1 0x05 0x02 0x54 0x01 0x54 0x02
        byte[] nonStringKey = [0x00, 0x53, 0x74, 0xC1, 0x05, 0x02, 0x54, 0x01, 0x54, 0x02];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSend(nonStringKey, AmqpMessageCodec.MessageFormat));

        // ApplicationProperties map with an odd count (1): 0x00 0x53 0x74 0xC1 0x04 0x01 0xA1 0x01 0x61
        byte[] oddCount = [0x00, 0x53, 0x74, 0xC1, 0x04, 0x01, 0xA1, 0x01, 0x61];
        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeSend(oddCount, AmqpMessageCodec.MessageFormat));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Coalesced_concurrent_inbound_sends_persist_valid_and_reject_invalid_messages(bool useSqlite)
    {
        DirectoryInfo? tempDir = useSqlite ? Directory.CreateTempSubdirectory("sbl-coalesce-") : null;
        try
        {
            int port = QueueDeliveryFixture.FreePort();
            string? dbPath = tempDir is null ? null : Path.Combine(tempDir.FullName, "broker.db");
            using var store = new QueueMetadataStore(dbPath);
            Assert.True(store.TryAdd(new QueueMetadata(
                "orders",
                """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>""")));
            using var host = new AmqpHost(port, store);
            host.Start();

            var connection = await ConnectAsync(port);
            try
            {
                var session = await OpenSessionAsync(connection);
                var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
                try
                {
                    const int totalCount = 64;
                    var sendTasks = new Task<Outcome>[totalCount];
                    for (int i = 0; i < totalCount; i++)
                    {
                        if (i % 8 == 3)
                        {
                            // Malformed AMQP body -> must receive DecodeError rejection
                            byte[] malformed = [0x00, 0x53, 0x75, 0xA0, 0x05, 0x61];
                            sendTasks[i] = SendAsync(sender, malformed);
                        }
                        else if (i % 8 == 7)
                        {
                            // Mismatched PartitionKey vs SessionId -> must receive InvalidField rejection
                            byte[] badPartition = AmqpMessageCodec.Encode(new AmqpMessageContent
                            {
                                MessageAnnotations = new AmqpAnnotationCollection(
                                [
                                    new(new AmqpSymbol("x-opt-partition-key"), "pk-a"),
                                ]),
                                Properties = new AmqpProperties
                                {
                                    MessageId = $"bad-pk-{i}",
                                    GroupId = "sess-b",
                                    FieldMask = 0x401,
                                },
                                Body = AmqpBody.FromData(["bad"u8.ToArray()]),
                            });
                            sendTasks[i] = SendAsync(sender, badPartition);
                        }
                        else
                        {
                            byte[] valid = EncodeMessage($"valid-{i}", $"body-{i}", new Dictionary<string, object?>
                            {
                                ["idx"] = i,
                            });
                            sendTasks[i] = SendAsync(sender, valid);
                        }
                    }

                    Outcome[] outcomes = await Task.WhenAll(sendTasks);
                    int validCount = 0;
                    for (int i = 0; i < totalCount; i++)
                    {
                        if (i % 8 == 3)
                        {
                            var rejected = Assert.IsType<Rejected>(outcomes[i]);
                            Assert.Equal(AmqpErrorCode.DecodeError.ToString(), rejected.Error!.Condition.ToString());
                        }
                        else if (i % 8 == 7)
                        {
                            var rejected = Assert.IsType<Rejected>(outcomes[i]);
                            Assert.Equal(AmqpErrorCode.InvalidField.ToString(), rejected.Error!.Condition.ToString());
                        }
                        else
                        {
                            Assert.IsType<Accepted>(outcomes[i]);
                            validCount++;
                        }
                    }

                    Assert.Equal(48, validCount);
                    Assert.True(host.Registry.TryGet("orders", out NativeEntityBinding? binding));
                    Assert.Equal(validCount, binding.RootQueue.Count);

                    IReadOnlyList<ReceivedMessage> peeked = binding.RootQueue.Peek(totalCount);
                    Assert.Equal(validCount, peeked.Count);
                    var seenIds = new HashSet<string>(peeked.Select(m => m.MessageId!), StringComparer.Ordinal);
                    for (int i = 0; i < totalCount; i++)
                    {
                        if (i % 8 is not (3 or 7))
                        {
                            Assert.Contains($"valid-{i}", seenIds);
                        }
                    }
                }
                finally
                {
                    await sender.CloseAsync(TimeSpan.FromSeconds(5));
                }
            }
            finally
            {
                await connection.CloseAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            tempDir?.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task High_credit_peek_lock_and_receive_and_delete_deliver_500_messages_without_stalling()
    {
        const int messageCount = 500;
        int port = QueueDeliveryFixture.FreePort();
        using var host = new AmqpHost(port);
        host.Start();

        Assert.True(host.Registry.TryGet("orders", out NativeEntityBinding? binding));
        MessageQueue queue = binding.RootQueue;
        for (int i = 0; i < messageCount; i++)
        {
            queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"m-{i}", $"payload-{i}")));
        }

        var connection = await ConnectAsync(port);
        try
        {
            var session = await OpenSessionAsync(connection);

            // 1. 500 unsettled PeekLock deliveries must all arrive without stalling at 100
            var peekLockReceiver = new ReceivingAmqpLink(
                session,
                ReceiverSettings("orders", credit: messageCount, settleMode: SettleMode.SettleOnDispose, autoSendFlow: false));
            var received = new ConcurrentQueue<AmqpMessage>();
            peekLockReceiver.RegisterMessageListener(msg => received.Enqueue(msg));
            await peekLockReceiver.OpenAsync(TimeSpan.FromSeconds(5));

            await UntilAsync(() => received.Count == messageCount, "all 500 unsettled PeekLock deliveries");
            Assert.Equal(messageCount, received.Count);

            var messages = received.ToArray();
            Task<Outcome>[] settlements = [.. messages.Select(m => DisposeAsync(peekLockReceiver, m, new Accepted()))];
            Outcome[] settledOutcomes = await Task.WhenAll(settlements);
            foreach (Outcome outcome in settledOutcomes)
            {
                Assert.IsType<Accepted>(outcome);
            }

            foreach (AmqpMessage msg in messages)
            {
                msg.Dispose();
            }

            Assert.Equal(0, queue.Count);
            await peekLockReceiver.CloseAsync(TimeSpan.FromSeconds(5));

            // 2. 500 ReceiveAndDelete (SettleOnSend) deliveries must succeed cleanly via fast-track
            for (int i = 0; i < messageCount; i++)
            {
                queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"rad-{i}", $"rad-payload-{i}")));
            }

            var radReceiver = new ReceivingAmqpLink(
                session,
                ReceiverSettings("orders", credit: messageCount, settleMode: SettleMode.SettleOnSend, autoSendFlow: false));
            var radReceived = new ConcurrentQueue<AmqpMessage>();
            radReceiver.RegisterMessageListener(msg => radReceived.Enqueue(msg));
            await radReceiver.OpenAsync(TimeSpan.FromSeconds(5));

            await UntilAsync(() => radReceived.Count == messageCount, "all 500 ReceiveAndDelete deliveries");
            Assert.Equal(messageCount, radReceived.Count);
            foreach (AmqpMessage msg in radReceived)
            {
                msg.Dispose();
            }

            Assert.Equal(0, queue.Count);
            await radReceiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static Dictionary<string, object?> BuildProperties(int count)
    {
        var props = new Dictionary<string, object?>(count, StringComparer.Ordinal);
        for (int i = 0; i < count; i++)
        {
            props[$"k{i}"] = (i % 5) switch
            {
                0 => $"val-{i}",
                1 => i,
                2 => (long)i * 1000L,
                3 => (i % 2) == 0,
                _ => i,
            };
        }

        return props;
    }

    private static byte[] BuildReferenceDeliveryBytes(
        ReceivedMessage received,
        bool peek,
        MessageState state,
        bool includeLockTokenAnnotation)
    {
        int wireState = state switch
        {
            MessageState.Active or MessageState.Locked => 0,
            MessageState.Deferred => 1,
            MessageState.Scheduled => 2,
            _ => throw new ArgumentOutOfRangeException(nameof(state)),
        };

        AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(received.PayloadMemory);

        var header = new AmqpHeader
        {
            Durable = envelope.Header?.Durable,
            Priority = envelope.Header?.Priority,
            Ttl = envelope.Header?.Ttl,
            FirstAcquirer = envelope.Header?.FirstAcquirer,
            DeliveryCount = (uint)Math.Max(0, received.DeliveryCount - 1),
            FieldMask = envelope.Header?.FieldMask ?? 0,
        };

        var annotations = new List<KeyValuePair<object?, object?>>();
        if (envelope.MessageAnnotations is { } existingAnnotations)
        {
            foreach (KeyValuePair<object?, object?> entry in existingAnnotations.Entries)
            {
                string key = AmqpAnnotationCollection.FormatKey(entry.Key);
                if (key is "x-opt-sequence-number" or "x-opt-enqueued-time" or "x-opt-locked-until" or "x-opt-message-state")
                {
                    continue;
                }

                annotations.Add(entry);
            }
        }

        annotations.Add(new(new AmqpSymbol("x-opt-sequence-number"), received.SequenceNumber));
        annotations.Add(new(new AmqpSymbol("x-opt-enqueued-time"), received.EnqueuedTime.UtcDateTime));
        if (received.LockedUntil is { } lockedUntil)
        {
            annotations.Add(new(new AmqpSymbol("x-opt-locked-until"), lockedUntil.UtcDateTime));
        }

        annotations.Add(new(new AmqpSymbol("x-opt-message-state"), wireState));

        AmqpProperties? properties = envelope.Properties;
        bool setExpiry = received.ExpiresAt is not null && (!peek || envelope.TimeToLive is not null);
        if (setExpiry)
        {
            properties = new AmqpProperties
            {
                MessageId = envelope.Properties?.MessageId,
                UserId = envelope.Properties?.UserId,
                To = envelope.Properties?.To,
                Subject = envelope.Properties?.Subject,
                ReplyTo = envelope.Properties?.ReplyTo,
                CorrelationId = envelope.Properties?.CorrelationId,
                ContentType = envelope.Properties?.ContentType,
                ContentEncoding = envelope.Properties?.ContentEncoding,
                AbsoluteExpiryTime = received.ExpiresAt!.Value.UtcDateTime,
                CreationTime = received.EnqueuedTime.UtcDateTime,
                GroupId = envelope.Properties?.GroupId,
                GroupSequence = envelope.Properties?.GroupSequence,
                ReplyToGroupId = envelope.Properties?.ReplyToGroupId,
                FieldMask = envelope.Properties?.FieldMask ?? 0,
            };
        }

        IReadOnlyDictionary<string, object?>? appProps = envelope.ApplicationProperties;
        if (received.DeadLetterReason is { } reason)
        {
            var merged = new Dictionary<string, object?>(StringComparer.Ordinal);
            if (appProps is not null)
            {
                foreach (KeyValuePair<string, object?> pair in appProps)
                {
                    merged[pair.Key] = pair.Value;
                }
            }

            merged[AmqpMessageCodec.DeadLetterReasonProperty] = reason;
            if (received.DeadLetterDescription is { } description)
            {
                merged[AmqpMessageCodec.DeadLetterErrorDescriptionProperty] = description;
            }

            appProps = merged;
        }

        AmqpAnnotationCollection? deliveryAnnotations = envelope.DeliveryAnnotations;
        if (includeLockTokenAnnotation && received.LockToken is { Length: 32 } hex)
        {
            var list = new List<KeyValuePair<object?, object?>>();
            if (deliveryAnnotations is not null)
            {
                foreach (KeyValuePair<object?, object?> entry in deliveryAnnotations.Entries)
                {
                    if (AmqpAnnotationCollection.FormatKey(entry.Key) is not "x-opt-lock-token")
                    {
                        list.Add(entry);
                    }
                }
            }

            list.Add(new(new AmqpSymbol("x-opt-lock-token"), new Guid(Convert.FromHexString(hex))));
            deliveryAnnotations = new AmqpAnnotationCollection(list);
        }

        return AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = header,
            DeliveryAnnotations = deliveryAnnotations,
            MessageAnnotations = new AmqpAnnotationCollection(annotations),
            Properties = properties,
            ApplicationProperties = appProps,
            Body = envelope.Body,
            Footer = envelope.Footer,
        });
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
