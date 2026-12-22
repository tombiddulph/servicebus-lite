package io.servicebuslite.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClient;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClientBuilder;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class AdministrationClientCapabilityTest {
    @BeforeAll
    static void installGuard() {
        LoopbackGuard.ensureInstalled();
        LoopbackGuard.takeBlockedConnections();
    }

    @Test
    void officialAdministrationClientDropsLocalEmulatorPortAndUsesHttps() {
        AtomicReference<java.net.URL> requested = new AtomicReference<>();
        HttpClient capture = request -> {
            requested.set(request.getUrl());
            return Mono.just(new EmptyNotFoundResponse(request));
        };

        ServiceBusAdministrationClient admin = new ServiceBusAdministrationClientBuilder()
                .connectionString(LiveTestSupport.ADMIN_CONNECTION_STRING)
                .httpClient(capture)
                .buildClient();

        assertFalse(admin.getQueueExists("orders"), "fake endpoint reports the queue missing");
        java.net.URL url = requested.get();
        assertEquals("https", url.getProtocol(), "Java admin client hardcodes https://{endpoint}");
        assertEquals("127.0.0.1", url.getHost());
        assertTrue(url.getPort() == -1 || url.getPort() == 443,
                "Java admin client must not use the emulator HTTP administration port, got " + url);
        assertTrue(url.getPath().startsWith("/orders"), "unexpected admin request path " + url);
        LiveTestSupport.assertNoExternalConnections();
    }

    private static final class EmptyNotFoundResponse extends HttpResponse {
        private EmptyNotFoundResponse(HttpRequest request) {
            super(request);
        }

        @Override
        public int getStatusCode() {
            return 404;
        }

        @Override
        public String getHeaderValue(String name) {
            return null;
        }

        @Override
        public HttpHeaders getHeaders() {
            return new HttpHeaders();
        }

        @Override
        public Flux<ByteBuffer> getBody() {
            return Flux.empty();
        }

        @Override
        public Mono<byte[]> getBodyAsByteArray() {
            return Mono.just(new byte[0]);
        }

        @Override
        public Mono<String> getBodyAsString() {
            return Mono.just("");
        }

        @Override
        public Mono<String> getBodyAsString(java.nio.charset.Charset charset) {
            return Mono.just("");
        }
    }
}
