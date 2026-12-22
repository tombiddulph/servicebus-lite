package io.servicebuslite.sdk;

import com.azure.core.amqp.AmqpRetryOptions;
import com.azure.core.amqp.AmqpTransportType;
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

final class LiveTestSupport {
    static final String AMQP_HOST = "127.0.0.1";
    static final String ADMIN_HOST = "127.0.0.1";
    static final int AMQP_PORT = Integer.parseInt(environment("SERVICEBUSLITE_TEST_AMQP_PORT", "15673"));
    static final int ADMIN_PORT = Integer.parseInt(environment("SERVICEBUSLITE_TEST_ADMIN_PORT", "15303"));
    static final String AMQP_CONNECTION_STRING = connectionString(AMQP_PORT);
    static final String ADMIN_CONNECTION_STRING = connectionString(ADMIN_PORT);
    static final Duration EMPTY_WAIT = Duration.ofSeconds(2);
    static final Duration RECEIVE_WAIT = Duration.ofSeconds(10);

    private LiveTestSupport() {
    }

    static void ensureReady() {
        LoopbackGuard.ensureInstalled();
        LoopbackGuard.takeBlockedConnections();
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        URI health = URI.create("http://" + ADMIN_HOST + ":" + ADMIN_PORT + "/health");
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        Throwable last = null;
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> response = http.send(
                        HttpRequest.newBuilder(health).timeout(Duration.ofSeconds(2)).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200 && response.body().contains("\"ready\":true")) {
                    return;
                }
                last = new AssertionError("health returned " + response.statusCode() + ": " + response.body());
            } catch (IOException exception) {
                last = exception;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for broker readiness", exception);
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for broker readiness", exception);
            }
        }
        throw new AssertionError("servicebus-lite is not ready at " + health, last);
    }

    static void assertNoExternalConnections() {
        LoopbackGuard.assertNoBlockedConnections();
    }

    static ServiceBusClientBuilder builder() {
        return builder(retryOptions(2, Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofSeconds(10)));
    }

    static ServiceBusClientBuilder builder(AmqpRetryOptions retryOptions) {
        return new ServiceBusClientBuilder()
                .connectionString(AMQP_CONNECTION_STRING)
                .transportType(AmqpTransportType.AMQP)
                .retryOptions(retryOptions);
    }

    static AmqpRetryOptions retryOptions(int maxRetries, Duration delay, Duration maxDelay, Duration tryTimeout) {
        return new AmqpRetryOptions()
                .setMaxRetries(maxRetries)
                .setDelay(delay)
                .setMaxDelay(maxDelay)
                .setTryTimeout(tryTimeout);
    }

    static String uniqueName(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    static String connectionString(int port) {
        return "Endpoint=sb://" + AMQP_HOST + ":" + port
                + ";SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;"
                + "UseDevelopmentEmulator=true;";
    }

    private static String environment(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
