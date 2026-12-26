package io.servicebuslite.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClient;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClientBuilder;
import com.azure.messaging.servicebus.administration.models.CorrelationRuleFilter;
import com.azure.messaging.servicebus.administration.models.CreateQueueOptions;
import com.azure.messaging.servicebus.administration.models.CreateRuleOptions;
import com.azure.messaging.servicebus.administration.models.CreateSubscriptionOptions;
import com.azure.messaging.servicebus.administration.models.CreateTopicOptions;
import com.azure.messaging.servicebus.administration.models.EmptyRuleAction;
import com.azure.messaging.servicebus.administration.models.NamespaceProperties;
import com.azure.messaging.servicebus.administration.models.QueueProperties;
import com.azure.messaging.servicebus.administration.models.QueueRuntimeProperties;
import com.azure.messaging.servicebus.administration.models.RuleProperties;
import com.azure.messaging.servicebus.administration.models.SqlRuleAction;
import com.azure.messaging.servicebus.administration.models.SqlRuleFilter;
import com.azure.messaging.servicebus.administration.models.SubscriptionProperties;
import com.azure.messaging.servicebus.administration.models.SubscriptionRuntimeProperties;
import com.azure.messaging.servicebus.administration.models.TopicProperties;
import com.azure.messaging.servicebus.administration.models.TopicRuntimeProperties;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class HttpsAdministrationLiveTest {
    private static final String CONNECTION_STRING = "Endpoint=sb://127.0.0.1;"
            + "SharedAccessKeyName=RootManageSharedAccessKey;"
            + "SharedAccessKey=SAS_KEY_VALUE;";

    @BeforeAll
    static void installGuard() {
        LoopbackGuard.ensureInstalled();
        LoopbackGuard.takeBlockedConnections();
    }

    private static ServiceBusAdministrationClient client() {
        Assumptions.assumeTrue(
                "true".equalsIgnoreCase(System.getenv("SERVICEBUSLITE_HTTPS_ADMIN_READY")),
                "Set SERVICEBUSLITE_HTTPS_ADMIN_READY=true and start the broker with HTTPS administration on port 443");
        return new ServiceBusAdministrationClientBuilder()
                .connectionString(CONNECTION_STRING)
                .buildClient();
    }

    @Test
    @Timeout(90)
    void officialMessagingClientSendsAndSettlesOverWebSockets443() {
        Assumptions.assumeTrue(
                "true".equalsIgnoreCase(System.getenv("SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED")),
                "Set SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true on the HTTPS broker");
        ServiceBusAdministrationClient admin = client();
        String queue = LiveTestSupport.uniqueName("java-ws");
        admin.createQueue(queue);
        try {
            ServiceBusClientBuilder builder = new ServiceBusClientBuilder()
                    .connectionString(CONNECTION_STRING)
                    .transportType(AmqpTransportType.AMQP_WEB_SOCKETS)
                    .retryOptions(LiveTestSupport.retryOptions(
                            1, Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofSeconds(10)));
            String body = "websocket-" + UUID.randomUUID();
            String id = UUID.randomUUID().toString();
            try (ServiceBusSenderClient sender = builder.sender().queueName(queue).buildClient();
                 ServiceBusReceiverClient receiver = builder.receiver().queueName(queue)
                         .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                         .prefetchCount(0)
                         .buildClient()) {
                ServiceBusMessage outgoing = new ServiceBusMessage(body).setMessageId(id);
                outgoing.getApplicationProperties().put("transport", "websocket");
                sender.sendMessage(outgoing);

                List<ServiceBusReceivedMessage> first = receive(receiver, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, first.size());
                assertEquals(body, first.get(0).getBody().toString());
                assertEquals(id, first.get(0).getMessageId());
                assertEquals("websocket", first.get(0).getApplicationProperties().get("transport"));
                long deliveryCount = first.get(0).getDeliveryCount();
                receiver.abandon(first.get(0));

                List<ServiceBusReceivedMessage> second = receive(receiver, LiveTestSupport.RECEIVE_WAIT);
                assertEquals(1, second.size(), "abandoned message should be redelivered over WebSockets");
                assertEquals(id, second.get(0).getMessageId());
                assertEquals(deliveryCount + 1, second.get(0).getDeliveryCount());
                receiver.complete(second.get(0));
                assertTrue(receive(receiver, LiveTestSupport.EMPTY_WAIT).isEmpty(),
                        "completed message should not be redelivered");
            }
            LiveTestSupport.assertNoExternalConnections();
        } finally {
            admin.deleteQueue(queue);
        }
    }

    private static List<ServiceBusReceivedMessage> receive(ServiceBusReceiverClient receiver, Duration wait) {
        List<ServiceBusReceivedMessage> messages = new ArrayList<>();
        receiver.receiveMessages(1, wait).forEach(messages::add);
        return messages;
    }

    @Test
    @Timeout(90)
    void officialAdministrationClientManagesEntitiesOverHttps443() {
        ServiceBusAdministrationClient admin = client();
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String queueName = "java-https-queue-" + suffix;
        String topicName = "java-https-topic-" + suffix;
        String subscriptionName = "java-https-sub-" + suffix;
        String sqlRuleName = "priority-" + suffix;
        String correlationRuleName = "notice-" + suffix;

        NamespaceProperties namespace = admin.getNamespaceProperties();
        assertNotNull(namespace.getName());
        assertFalse(namespace.getName().isBlank());
        assertNotNull(namespace.getMessagingSku());

        QueueProperties createdQueue = admin.createQueue(queueName, new CreateQueueOptions()
                .setMaxDeliveryCount(4)
                .setDefaultMessageTimeToLive(Duration.ofHours(4)));
        assertEquals(queueName, createdQueue.getName());
        assertEquals(4, createdQueue.getMaxDeliveryCount());
        assertEquals(Duration.ofHours(4), createdQueue.getDefaultMessageTimeToLive());

        QueueProperties fetchedQueue = admin.getQueue(queueName);
        assertEquals(queueName, fetchedQueue.getName());
        assertEquals(Duration.ofHours(4), fetchedQueue.getDefaultMessageTimeToLive());
        assertTrue(admin.getQueueExists(queueName));

        boolean queueListed = false;
        for (QueueProperties queue : admin.listQueues()) {
            if (queueName.equals(queue.getName())) {
                queueListed = true;
            }
        }
        assertTrue(queueListed, "listQueues did not include " + queueName);

        fetchedQueue.setMaxDeliveryCount(7);
        QueueProperties updatedQueue = admin.updateQueue(fetchedQueue);
        assertEquals(7, updatedQueue.getMaxDeliveryCount());

        QueueRuntimeProperties queueRuntime = admin.getQueueRuntimeProperties(queueName);
        assertEquals(0, queueRuntime.getActiveMessageCount());
        assertEquals(0, queueRuntime.getTotalMessageCount());
        assertNotNull(queueRuntime.getCreatedAt());
        assertNotNull(queueRuntime.getUpdatedAt());
        assertNotNull(queueRuntime.getAccessedAt());

        TopicProperties createdTopic = admin.createTopic(topicName, new CreateTopicOptions()
                .setDefaultMessageTimeToLive(Duration.ofHours(4)));
        assertEquals(topicName, createdTopic.getName());
        assertEquals(Duration.ofHours(4), createdTopic.getDefaultMessageTimeToLive());

        TopicProperties fetchedTopic = admin.getTopic(topicName);
        assertEquals(topicName, fetchedTopic.getName());
        assertTrue(admin.getTopicExists(topicName));

        boolean topicListed = false;
        for (TopicProperties topic : admin.listTopics()) {
            if (topicName.equals(topic.getName())) {
                topicListed = true;
            }
        }
        assertTrue(topicListed, "listTopics did not include " + topicName);

        fetchedTopic.setUserMetadata("java-https");
        TopicProperties updatedTopic = admin.updateTopic(fetchedTopic);
        assertEquals("java-https", updatedTopic.getUserMetadata());

        SubscriptionProperties createdSubscription = admin.createSubscription(
                topicName,
                subscriptionName,
                new CreateSubscriptionOptions().setMaxDeliveryCount(5));
        assertEquals(topicName, createdSubscription.getTopicName());
        assertEquals(subscriptionName, createdSubscription.getSubscriptionName());
        assertEquals(5, createdSubscription.getMaxDeliveryCount());

        SubscriptionProperties fetchedSubscription = admin.getSubscription(topicName, subscriptionName);
        assertEquals(5, fetchedSubscription.getMaxDeliveryCount());
        assertTrue(admin.getSubscriptionExists(topicName, subscriptionName));

        boolean subscriptionListed = false;
        for (SubscriptionProperties subscription : admin.listSubscriptions(topicName)) {
            if (subscriptionName.equals(subscription.getSubscriptionName())) {
                subscriptionListed = true;
            }
        }
        assertTrue(subscriptionListed, "listSubscriptions did not include " + subscriptionName);

        fetchedSubscription.setMaxDeliveryCount(6);
        SubscriptionProperties updatedSubscription = admin.updateSubscription(fetchedSubscription);
        assertEquals(6, updatedSubscription.getMaxDeliveryCount());
        admin.deleteRule(topicName, subscriptionName, "$Default");

        SubscriptionRuntimeProperties subscriptionRuntime =
                admin.getSubscriptionRuntimeProperties(topicName, subscriptionName);
        assertEquals(0, subscriptionRuntime.getActiveMessageCount());
        assertEquals(0, subscriptionRuntime.getTotalMessageCount());
        assertNotNull(subscriptionRuntime.getCreatedAt());
        assertNotNull(subscriptionRuntime.getUpdatedAt());
        assertNotNull(subscriptionRuntime.getAccessedAt());

        // SDK 7.19.2's four-argument createRule overload takes (topic, rule, subscription, options),
        // unlike the three-argument overload and the other rule operations.
        RuleProperties createdSqlRule = admin.createRule(
                topicName,
                sqlRuleName,
                subscriptionName,
                new CreateRuleOptions(new SqlRuleFilter("user.Priority >= 2"))
                        .setAction(new SqlRuleAction("SET user.Route = 'high'")));
        assertEquals(sqlRuleName, createdSqlRule.getName());
        SqlRuleFilter createdSqlFilter = assertInstanceOf(SqlRuleFilter.class, createdSqlRule.getFilter());
        assertEquals("user.Priority >= 2", createdSqlFilter.getSqlExpression());
        SqlRuleAction createdSqlAction = assertInstanceOf(SqlRuleAction.class, createdSqlRule.getAction());
        assertEquals("SET user.Route = 'high'", createdSqlAction.getSqlExpression());

        RuleProperties fetchedSqlRule = admin.getRule(topicName, subscriptionName, sqlRuleName);
        assertEquals(sqlRuleName, fetchedSqlRule.getName());
        assertEquals("user.Priority >= 2",
                assertInstanceOf(SqlRuleFilter.class, fetchedSqlRule.getFilter()).getSqlExpression());

        CorrelationRuleFilter correlationFilter = new CorrelationRuleFilter();
        correlationFilter.setCorrelationId("corr-1");
        correlationFilter.setLabel("notice");
        Map<String, Object> properties = new HashMap<>();
        properties.put("region", "west");
        properties.put("urgent", true);
        correlationFilter.getProperties().putAll(properties);
        RuleProperties createdCorrelationRule = admin.createRule(
                topicName,
                correlationRuleName,
                subscriptionName,
                new CreateRuleOptions(correlationFilter));
        assertEquals(correlationRuleName, createdCorrelationRule.getName());

        RuleProperties fetchedCorrelationRule =
                admin.getRule(topicName, subscriptionName, correlationRuleName);
        assertEquals(correlationRuleName, fetchedCorrelationRule.getName());
        CorrelationRuleFilter fetchedCorrelationFilter =
                assertInstanceOf(CorrelationRuleFilter.class, fetchedCorrelationRule.getFilter());
        assertEquals("corr-1", fetchedCorrelationFilter.getCorrelationId());
        assertEquals("notice", fetchedCorrelationFilter.getLabel());
        assertEquals("west", fetchedCorrelationFilter.getProperties().get("region"));
        // SDK 7.19.2 serializes every correlation application property as xsd:string.
        assertEquals("true", fetchedCorrelationFilter.getProperties().get("urgent"));
        assertInstanceOf(EmptyRuleAction.class, fetchedCorrelationRule.getAction());

        Set<String> listedRules = new HashSet<>();
        for (RuleProperties rule : admin.listRules(topicName, subscriptionName)) {
            listedRules.add(rule.getName());
        }
        assertTrue(listedRules.contains(sqlRuleName), "listRules did not include " + sqlRuleName);
        assertTrue(listedRules.contains(correlationRuleName), "listRules did not include " + correlationRuleName);

        fetchedSqlRule.setFilter(new SqlRuleFilter("user.Priority >= 3"));
        fetchedSqlRule.setAction(new SqlRuleAction("SET user.Route = 'urgent'"));
        RuleProperties updatedSqlRule = admin.updateRule(topicName, subscriptionName, fetchedSqlRule);
        assertEquals("user.Priority >= 3",
                assertInstanceOf(SqlRuleFilter.class, updatedSqlRule.getFilter()).getSqlExpression());
        assertEquals("SET user.Route = 'urgent'",
                assertInstanceOf(SqlRuleAction.class, updatedSqlRule.getAction()).getSqlExpression());

        TopicRuntimeProperties topicRuntime = admin.getTopicRuntimeProperties(topicName);
        assertEquals(1, topicRuntime.getSubscriptionCount());
        assertEquals(1, topicRuntime.getSqlFilterCount());
        assertEquals(1, topicRuntime.getCorrelationFilterCount());
        assertNotNull(topicRuntime.getCreatedAt());

        admin.deleteRule(topicName, subscriptionName, correlationRuleName);
        admin.deleteRule(topicName, subscriptionName, sqlRuleName);
        admin.deleteSubscription(topicName, subscriptionName);
        admin.deleteTopic(topicName);
        admin.deleteQueue(queueName);

        assertFalse(admin.getQueueExists(queueName));
        assertFalse(admin.getTopicExists(topicName));
        assertFalse(admin.getSubscriptionExists(topicName, subscriptionName));
        LiveTestSupport.assertNoExternalConnections();
    }
}
