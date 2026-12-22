package io.servicebuslite.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class NetworkGuardTest {
    @BeforeAll
    static void installGuard() {
        LoopbackGuard.ensureInstalled();
    }

    @Test
    void nonLoopbackConnectIsBlockedAndRecorded() {
        LoopbackGuard.takeBlockedConnections();
        try (Socket socket = new Socket()) {
            SecurityException exception = assertThrows(SecurityException.class,
                    () -> socket.connect(new InetSocketAddress("192.0.2.1", 443), 500));
            assertEquals("servicebus-lite Java suite blocked non-loopback connection to 192.0.2.1:443",
                    exception.getMessage());
        } catch (java.io.IOException exception) {
            throw new AssertionError(exception);
        }
        List<String> blocked = LoopbackGuard.takeBlockedConnections();
        assertEquals(List.of("192.0.2.1:443"), blocked);
    }

    @Test
    void sdkAttemptToReachExternalEndpointIsBlockedAndRecorded() {
        LoopbackGuard.takeBlockedConnections();
        String externalConnectionString =
                "Endpoint=sb://192.0.2.1:15673;SharedAccessKeyName=RootManageSharedAccessKey;"
                        + "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
        ServiceBusClientBuilder builder = new ServiceBusClientBuilder()
                .connectionString(externalConnectionString)
                .retryOptions(LiveTestSupport.retryOptions(
                        0, Duration.ofMillis(10), Duration.ofMillis(20), Duration.ofSeconds(1)));
        try (ServiceBusSenderClient sender = builder.sender().queueName("orders").buildClient()) {
            try {
                sender.sendMessage(new com.azure.messaging.servicebus.ServiceBusMessage("blocked"));
            } catch (RuntimeException expected) {
                // The SDK wraps the guard's SecurityException in its connection failure path.
            }
        }
        List<String> blocked = drainBlockedAttempts();
        assertTrue(blocked.contains("192.0.2.1:15673"),
                "SDK transport attempted an unguarded external connection: " + blocked);
    }

    private static List<String> drainBlockedAttempts() {
        List<String> all = new java.util.ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        long quietSince = System.nanoTime();
        while (System.nanoTime() < deadline) {
            List<String> batch = LoopbackGuard.takeBlockedConnections();
            if (!batch.isEmpty()) {
                all.addAll(batch);
                quietSince = System.nanoTime();
            }
            if (!all.isEmpty() && System.nanoTime() - quietSince >= Duration.ofMillis(300).toNanos()) {
                break;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError(exception);
            }
        }
        return all;
    }
}
