package io.servicebuslite.sdk;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Minimal HTTP management client used only to prepare topology for messaging tests. */
final class RawAdminClient {
    private static final String ATOM_NS = "http://www.w3.org/2005/Atom";
    private static final String SERVICE_BUS_NS = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    private final HttpClient http;
    private final String baseUrl;

    RawAdminClient(String adminHost, int adminPort) {
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        this.baseUrl = "http://" + adminHost + ":" + adminPort + "/";
    }

    void createQueue(String name) {
        String body = entry("QueueDescription", "<QueueDescription xmlns=\"" + SERVICE_BUS_NS + "\"/>");
        put(name, body);
    }

    void createTopic(String name) {
        String body = entry("TopicDescription", "<TopicDescription xmlns=\"" + SERVICE_BUS_NS + "\"/>");
        put(name, body);
    }

    void createSubscription(String topic, String subscription) {
        String body = entry("SubscriptionDescription",
                "<SubscriptionDescription xmlns=\"" + SERVICE_BUS_NS + "\"/>");
        put(topic + "/Subscriptions/" + subscription, body);
    }

    void createSqlRule(String topic, String subscription, String ruleName, String filter, String action) {
        String rule = "<RuleDescription xmlns=\"" + SERVICE_BUS_NS
                + "\" xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\">"
                + "<Name>" + escape(ruleName) + "</Name>"
                + "<Filter xsi:type=\"SqlFilter\"><SqlExpression>" + escape(filter) + "</SqlExpression></Filter>"
                + (action == null ? ""
                : "<Action xsi:type=\"SqlRuleAction\"><SqlExpression>" + escape(action) + "</SqlExpression></Action>")
                + "</RuleDescription>";
        put(topic + "/Subscriptions/" + subscription + "/Rules/" + ruleName, entry("RuleDescription", rule));
    }

    void deleteEntity(String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(10))
                    .DELETE()
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 204 && response.statusCode() != 404) {
                throw new AssertionError("DELETE " + path + " returned " + response.statusCode() + ": " + response.body());
            }
        } catch (IOException exception) {
            throw new AssertionError("DELETE " + path + " failed", exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError("DELETE " + path + " interrupted", exception);
        }
    }

    private void put(String path, String body) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/atom+xml;type=entry")
                    .PUT(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new AssertionError("PUT " + path + " returned " + response.statusCode() + ": " + response.body());
            }
        } catch (IOException exception) {
            throw new AssertionError("PUT " + path + " failed", exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError("PUT " + path + " interrupted", exception);
        }
    }

    private static String entry(String description, String content) {
        return "<entry xmlns=\"" + ATOM_NS + "\"><content type=\"application/xml\">"
                + content + "</content></entry>";
    }

    private static String escape(String value) {
        return value.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");
    }
}
