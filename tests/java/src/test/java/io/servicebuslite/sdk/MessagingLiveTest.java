package io.servicebuslite.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.core.amqp.exception.AmqpErrorCondition;
import com.azure.core.amqp.exception.AmqpException;
import com.azure.core.util.IterableStream;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusException;
import com.azure.messaging.servicebus.ServiceBusFailureReason;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.messaging.servicebus.models.DeadLetterOptions;
import com.azure.messaging.servicebus.models.ServiceBusMessageState;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import com.azure.messaging.servicebus.models.SubQueue;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class MessagingLiveTest {
    private static final RawAdminClient ADMIN = new RawAdminClient(LiveTestSupport.ADMIN_HOST, LiveTestSupport.ADMIN_PORT);

    @BeforeAll
    static void ready() {
        LiveTestSupport.ensureReady();
    }

    @AfterAll
    static void noExternalConnections() {
        LiveTestSupport.assertNoExternalConnections();
    }

    @Test
    void sendReceiveCompleteAndEmptyTimeout() {
        String queue = LiveTestSupport.uniqueName("java-queue");
        ADMIN.createQueue(queue);
        try {
            String body = "java-smoke-" + UUID.randomUUID();
            String messageId = "id-" + UUID.randomUUID();
            try (ServiceBusSenderClient sender = LiveTestSupport.builder().sender().queueName(queue).buildClient();
                 ServiceBusReceiverClient receiver = LiveTestSupport.builder().receiver()
                         .queueName(queue)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                ServiceBusMessage outgoing = new ServiceBusMessage(body)
                        .setMessageId(messageId)
                        .setCorrelationId("corr-1")
                        .setSubject("smoke")
                        .setContentType("text/plain");
                outgoing.getApplicationProperties().put("region", "west");
                outgoing.getApplicationProperties().put("attempt", 1);
                sender.sendMessage(outgoing);

                List<ServiceBusReceivedMessage> received = receive(receiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, received.size(), "expected one locked delivery");
                ServiceBusReceivedMessage message = received.get(0);
                assertEquals(body, message.getBody().toString());
                assertEquals(messageId, message.getMessageId());
                assertEquals("corr-1", message.getCorrelationId());
                assertEquals("smoke", message.getSubject());
                assertEquals("text/plain", message.getContentType());
                assertEquals("west", message.getApplicationProperties().get("region"));
                receiver.complete(message);

                long started = System.nanoTime();
                List<ServiceBusReceivedMessage> empty = assertTimeout(Duration.ofSeconds(8),
                        () -> receive(receiver, 1, LiveTestSupport.EMPTY_WAIT));
                long elapsedMillis = Duration.ofNanos(System.nanoTime() - started).toMillis();
                assertTrue(empty.isEmpty(), "completed queue should be empty");
                assertTrue(elapsedMillis >= 500, "empty receive should wait for the configured timeout");
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(queue);
        }
    }

    @Test
    void peekObservesQueuedMessageWithoutLockingIt() {
        String queue = LiveTestSupport.uniqueName("java-peek");
        ADMIN.createQueue(queue);
        try {
            String body = "java-peek-" + UUID.randomUUID();
            String messageId = "id-" + UUID.randomUUID();
            try (ServiceBusSenderClient sender = LiveTestSupport.builder().sender().queueName(queue).buildClient();
                 ServiceBusReceiverClient receiver = LiveTestSupport.builder().receiver()
                         .queueName(queue)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                ServiceBusMessage outgoing = new ServiceBusMessage(body)
                        .setMessageId(messageId)
                        .setSubject("peek-subject");
                outgoing.getApplicationProperties().put("region", "west");
                sender.sendMessage(outgoing);

                ServiceBusReceivedMessage peeked = assertTimeout(Duration.ofSeconds(20),
                        () -> receiver.peekMessage());
                assertNotNull(peeked, "peek should observe the queued message");
                assertEquals(body, peeked.getBody().toString());
                assertEquals(messageId, peeked.getMessageId());
                assertEquals("peek-subject", peeked.getSubject());
                assertEquals("west", peeked.getApplicationProperties().get("region"));

                ServiceBusReceivedMessage peekedAgain = receiver.peekMessage(peeked.getSequenceNumber());
                assertNotNull(peekedAgain, "peeking at the same sequence should still observe the message");
                assertEquals(peeked.getSequenceNumber(), peekedAgain.getSequenceNumber());

                List<ServiceBusReceivedMessage> received = receive(receiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, received.size(), "peeked message should still be receivable");
                assertEquals(peeked.getSequenceNumber(), received.get(0).getSequenceNumber());
                receiver.complete(received.get(0));
                assertNull(receiver.peekMessage(), "peek should be empty after completion");
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(queue);
        }
    }

    @Test
    void abandonMakesMessageAvailableAgain() {
        String queue = LiveTestSupport.uniqueName("java-abandon");
        ADMIN.createQueue(queue);
        try {
            String body = "java-abandon-" + UUID.randomUUID();
            String messageId = "id-" + UUID.randomUUID();
            try (ServiceBusSenderClient sender = LiveTestSupport.builder().sender().queueName(queue).buildClient();
                 ServiceBusReceiverClient receiver = LiveTestSupport.builder().receiver()
                         .queueName(queue)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                sender.sendMessage(new ServiceBusMessage(body).setMessageId(messageId));

                List<ServiceBusReceivedMessage> first = receive(receiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, first.size(), "expected first delivery");
                ServiceBusReceivedMessage original = first.get(0);
                long initialDeliveryCount = original.getDeliveryCount();
                assertEquals(0, initialDeliveryCount, "first delivery count should expose the 0-based AMQP header");
                assertTimeout(Duration.ofSeconds(10), () -> receiver.abandon(original));

                List<ServiceBusReceivedMessage> redelivered = receive(receiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, redelivered.size(), "abandoned message should be redelivered");
                ServiceBusReceivedMessage retry = redelivered.get(0);
                assertEquals(body, retry.getBody().toString());
                assertEquals(messageId, retry.getMessageId());
                assertEquals(initialDeliveryCount + 1, retry.getDeliveryCount(),
                        "abandon should increment the Java SDK delivery count");
                receiver.complete(retry);

                assertTrue(receive(receiver, 1, LiveTestSupport.EMPTY_WAIT).isEmpty(),
                        "queue should be empty after completing the redelivery");
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(queue);
        }
    }

    @Test
    void deadLetterMovesMessageToDeadLetterQueue() {
        String queue = LiveTestSupport.uniqueName("java-dlq");
        ADMIN.createQueue(queue);
        try {
            String body = "java-dlq-" + UUID.randomUUID();
            String messageId = "id-" + UUID.randomUUID();
            try (ServiceBusSenderClient sender = LiveTestSupport.builder().sender().queueName(queue).buildClient();
                 ServiceBusReceiverClient receiver = LiveTestSupport.builder().receiver()
                         .queueName(queue)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient();
                 ServiceBusReceiverClient dlq = LiveTestSupport.builder().receiver()
                         .queueName(queue)
                         .subQueue(SubQueue.DEAD_LETTER_QUEUE)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                sender.sendMessage(new ServiceBusMessage(body).setMessageId(messageId));

                List<ServiceBusReceivedMessage> received = receive(receiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, received.size(), "expected message before dead-lettering");
                assertTimeout(Duration.ofSeconds(10), () -> receiver.deadLetter(received.get(0),
                        new DeadLetterOptions()
                                .setDeadLetterReason("JavaSmoke")
                                .setDeadLetterErrorDescription("dead-lettered by the Java compatibility suite")));

                assertTrue(receive(receiver, 1, LiveTestSupport.EMPTY_WAIT).isEmpty(),
                        "main queue should be empty after dead-lettering");

                List<ServiceBusReceivedMessage> deadLetters = receive(dlq, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, deadLetters.size(), "expected the message in the dead-letter queue");
                ServiceBusReceivedMessage deadLetter = deadLetters.get(0);
                assertEquals(body, deadLetter.getBody().toString());
                assertEquals(messageId, deadLetter.getMessageId());
                assertEquals("JavaSmoke", deadLetter.getDeadLetterReason());
                assertEquals("dead-lettered by the Java compatibility suite",
                        deadLetter.getDeadLetterErrorDescription());
                dlq.complete(deadLetter);

                assertTrue(receive(dlq, 1, LiveTestSupport.EMPTY_WAIT).isEmpty(),
                        "dead-letter queue should be empty after completion");
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(queue);
        }
    }

    @Test
    void topicRoutesToDefaultAndSqlFilteredSubscriptions() {
        String topic = LiveTestSupport.uniqueName("java-topic");
        String west = "west";
        String all = "all";
        ADMIN.createTopic(topic);
        try {
            ADMIN.createSubscription(topic, all);
            ADMIN.createSubscription(topic, west);
            ADMIN.createSqlRule(topic, west, "western", "region = 'west'", "SET routed = 'yes'");
            ADMIN.deleteEntity(topic + "/Subscriptions/" + west + "/Rules/%24Default");

            String westBody = "java-west-" + UUID.randomUUID();
            String eastBody = "java-east-" + UUID.randomUUID();
            String westId = "id-" + UUID.randomUUID();
            String eastId = "id-" + UUID.randomUUID();
            try (ServiceBusSenderClient sender = LiveTestSupport.builder().sender().topicName(topic).buildClient();
                 ServiceBusReceiverClient westReceiver = LiveTestSupport.builder().receiver()
                         .topicName(topic)
                         .subscriptionName(west)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient();
                 ServiceBusReceiverClient allReceiver = LiveTestSupport.builder().receiver()
                         .topicName(topic)
                         .subscriptionName(all)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                ServiceBusMessage westMessage = new ServiceBusMessage(westBody).setMessageId(westId);
                westMessage.getApplicationProperties().put("region", "west");
                ServiceBusMessage eastMessage = new ServiceBusMessage(eastBody).setMessageId(eastId);
                eastMessage.getApplicationProperties().put("region", "east");
                sender.sendMessage(westMessage);
                sender.sendMessage(eastMessage);

                List<ServiceBusReceivedMessage> westMessages = receive(westReceiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, westMessages.size(), "filtered subscription should receive the matching message");
                ServiceBusReceivedMessage routed = westMessages.get(0);
                assertEquals(westBody, routed.getBody().toString());
                assertEquals(westId, routed.getMessageId());
                assertEquals("west", routed.getApplicationProperties().get("region"));
                assertEquals("yes", routed.getApplicationProperties().get("routed"));
                westReceiver.complete(routed);

                List<ServiceBusReceivedMessage> notRouted = receive(westReceiver, 1, LiveTestSupport.EMPTY_WAIT);
                assertTrue(notRouted.isEmpty(), "filtered subscription should not receive the east message");

                List<ServiceBusReceivedMessage> allMessages = receive(allReceiver, 2, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(2, allMessages.size(), "default subscription should receive both publishes");
                Set<String> ids = new HashSet<>();
                for (ServiceBusReceivedMessage message : allMessages) {
                    ids.add(message.getMessageId());
                    assertNull(message.getApplicationProperties().get("routed"),
                            "SQL action should only apply to the matching subscription");
                    allReceiver.complete(message);
                }
                assertEquals(Set.of(westId, eastId), ids);
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(topic);
        }
    }

    @Test
    void deferredReceiveCompletesAndReportsMissingSequence() {
        String queue = LiveTestSupport.uniqueName("java-deferred");
        ADMIN.createQueue(queue);
        try {
            String body = "java-deferred-" + UUID.randomUUID();
            String messageId = "id-" + UUID.randomUUID();
            try (ServiceBusSenderClient sender = LiveTestSupport.builder().sender().queueName(queue).buildClient();
                 ServiceBusReceiverClient receiver = LiveTestSupport.builder().receiver()
                         .queueName(queue)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                sender.sendMessage(new ServiceBusMessage(body).setMessageId(messageId));

                List<ServiceBusReceivedMessage> received = receive(receiver, 1, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, received.size(), "expected one locked delivery to defer");
                ServiceBusReceivedMessage original = received.get(0);
                long sequenceNumber = original.getSequenceNumber();
                assertTimeout(Duration.ofSeconds(10), () -> receiver.defer(original));
                assertTrue(receive(receiver, 1, LiveTestSupport.EMPTY_WAIT).isEmpty(),
                        "deferred message should not be delivered normally");

                ServiceBusReceivedMessage deferred = assertTimeout(Duration.ofSeconds(20),
                        () -> receiver.receiveDeferredMessage(sequenceNumber));
                assertNotNull(deferred, "expected deferred message by sequence number");
                assertEquals(body, deferred.getBody().toString());
                assertEquals(messageId, deferred.getMessageId());
                assertEquals(sequenceNumber, deferred.getSequenceNumber());
                assertEquals(ServiceBusMessageState.DEFERRED, deferred.getState());
                receiver.complete(deferred);

                assertTrue(receive(receiver, 1, LiveTestSupport.EMPTY_WAIT).isEmpty(),
                        "queue should be empty after completing deferred message");
                ServiceBusException missing = assertThrows(ServiceBusException.class,
                        () -> receiver.receiveDeferredMessage(sequenceNumber));
                // ServiceBus 7.19.2 treats 404 message-not-found as an empty deferred flux,
                // so the single-sequence convenience call surfaces GENERAL_ERROR wrapping
                // NoSuchElementException rather than MESSAGE_NOT_FOUND.
                assertTrue(
                        missing.getReason() == ServiceBusFailureReason.MESSAGE_NOT_FOUND
                                || (missing.getReason() == ServiceBusFailureReason.GENERAL_ERROR
                                    && missing.getCause() instanceof java.util.NoSuchElementException),
                        "completed deferred sequence should surface a not-found failure, got "
                                + missing.getReason() + ": " + missing);
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(queue);
        }
    }

    @Test
    void missingEntityFailsWithinTimeout() {
        String missing = LiveTestSupport.uniqueName("java-missing");
        ServiceBusClientBuilder clientBuilder = LiveTestSupport.builder(
                LiveTestSupport.retryOptions(0, Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofSeconds(5)));

        assertTimeout(Duration.ofSeconds(20), () -> {
            ServiceBusSenderClient sender = clientBuilder.sender().queueName(missing).buildClient();
            try {
                ServiceBusException exception = assertThrows(ServiceBusException.class,
                        () -> sender.sendMessage(new ServiceBusMessage("missing-entity")));
                assertEquals(ServiceBusFailureReason.MESSAGING_ENTITY_NOT_FOUND, exception.getReason(),
                        "timed send to a missing queue should map to MESSAGING_ENTITY_NOT_FOUND");
                assertMissingEntityCause(exception);
            } finally {
                sender.close();
            }
        });

        assertTimeout(Duration.ofSeconds(20), () -> {
            try (ServiceBusReceiverClient receiver = clientBuilder.receiver()
                    .queueName(missing)
                    .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                    .prefetchCount(0)
                    .buildClient()) {
                RuntimeException exception = assertThrows(RuntimeException.class,
                        () -> receive(receiver, 1, Duration.ofSeconds(2)));
                // ServiceBus 7.19.2 terminates the receiver and currently surfaces the
                // CBS NOT_FOUND failure inside a RuntimeException cause chain.
                assertMissingEntityCause(exception);
            }
        });
        LiveTestSupport.assertNoExternalConnections();
    }

    @Test
    void websocketTransportIsRejected() {
        String queue = LiveTestSupport.uniqueName("java-ws");
        ADMIN.createQueue(queue);
        try {
            ServiceBusClientBuilder websocketBuilder = new ServiceBusClientBuilder()
                    .connectionString(LiveTestSupport.AMQP_CONNECTION_STRING)
                    .transportType(AmqpTransportType.AMQP_WEB_SOCKETS)
                    .retryOptions(LiveTestSupport.retryOptions(
                            0, Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofSeconds(3)));
            assertTimeout(Duration.ofSeconds(15), () -> {
                try (ServiceBusSenderClient sender = websocketBuilder.sender().queueName(queue).buildClient()) {
                    RuntimeException failure = assertThrows(RuntimeException.class,
                            () -> sender.sendMessage(new ServiceBusMessage("websocket-must-not-work")));
                    // Reactor's blocking read can time out before the SDK wraps the transport failure.
                    if (!(failure instanceof ServiceBusException)
                            && !(failure instanceof IllegalStateException
                                && failure.getCause() instanceof TimeoutException
                                && failure.getMessage() != null
                                && failure.getMessage().startsWith("Timeout on blocking read for "))) {
                        throw failure;
                    }
                }
                try (ServiceBusReceiverClient receiver = LiveTestSupport.builder().receiver()
                        .queueName(queue).buildClient()) {
                    assertNull(receiver.peekMessage(), "failed WebSocket send must leave the queue empty");
                }
            });
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            ADMIN.deleteEntity(queue);
        }
    }

    private static void assertMissingEntityCause(Throwable exception) {
        Throwable current = exception;
        while (current != null) {
            if (current instanceof ServiceBusException busException) {
                assertEquals(ServiceBusFailureReason.MESSAGING_ENTITY_NOT_FOUND,
                        busException.getReason(),
                        "unexpected Service Bus failure reason");
                return;
            }
            if (current instanceof AmqpException amqpException) {
                assertEquals(AmqpErrorCondition.NOT_FOUND, amqpException.getErrorCondition(),
                        "unexpected AMQP error condition");
                return;
            }
            current = current.getCause();
        }
        throw new AssertionError("exception did not carry a mapped not-found error: " + exception,
                exception);
    }

    private static List<ServiceBusReceivedMessage> receive(
            ServiceBusReceiverClient receiver, int maxMessages, Duration wait) {
        IterableStream<ServiceBusReceivedMessage> stream = receiver.receiveMessages(maxMessages, wait);
        List<ServiceBusReceivedMessage> messages = new ArrayList<>();
        for (ServiceBusReceivedMessage message : stream) {
            messages.add(message);
        }
        return messages;
    }
}
