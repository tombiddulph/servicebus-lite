package io.servicebuslite.sdk;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import java.time.Duration;

/**
 * Copyable Java SDK quick-start for Service Bus Lite.
 *
 * <p>Run with the pinned com.azure:azure-messaging-servicebus dependency and a local broker
 * listening on AMQP port 15673. Pass a different connection string or queue name as arguments.
 */
public final class Quickstart {
    private static final String DEFAULT_CONNECTION_STRING =
            "Endpoint=sb://127.0.0.1:15673;SharedAccessKeyName=RootManageSharedAccessKey;"
                    + "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private Quickstart() {
    }

    public static void main(String[] args) {
        String connectionString = args.length > 0 ? args[0] : DEFAULT_CONNECTION_STRING;
        String queue = args.length > 1 ? args[1] : "orders";

        try (ServiceBusSenderClient sender = new ServiceBusClientBuilder()
                .connectionString(connectionString)
                .sender()
                .queueName(queue)
                .buildClient()) {
            sender.sendMessage(new ServiceBusMessage("hello from the Java quick-start"));
        }

        try (ServiceBusReceiverClient receiver = new ServiceBusClientBuilder()
                .connectionString(connectionString)
                .receiver()
                .queueName(queue)
                .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                .buildClient()) {
            for (ServiceBusReceivedMessage message : receiver.receiveMessages(1, Duration.ofSeconds(10))) {
                System.out.println("Received: " + message.getBody().toString());
                receiver.complete(message);
            }
        }
    }
}
