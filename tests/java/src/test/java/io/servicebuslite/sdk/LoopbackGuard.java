package io.servicebuslite.sdk;

import java.security.Permission;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Test-only SecurityManager that records and rejects non-loopback socket connects.
 *
 * <p>Java 21 still supports SecurityManager when the JVM starts with
 * {@code -Djava.security.manager=allow}. The surefire configuration enables that flag so the
 * suite can prove that the SDK never tries to leave loopback, including during error paths.
 */
final class LoopbackGuard extends SecurityManager {
    private static final Object LOCK = new Object();
    private static final List<String> BLOCKED = new ArrayList<>();
    private static boolean installed;

    private LoopbackGuard() {
    }

    static void ensureInstalled() {
        synchronized (LOCK) {
            if (installed) {
                return;
            }
            System.setSecurityManager(new LoopbackGuard());
            installed = true;
        }
    }

    static List<String> takeBlockedConnections() {
        synchronized (LOCK) {
            List<String> copy = List.copyOf(BLOCKED);
            BLOCKED.clear();
            return copy;
        }
    }

    static void assertNoBlockedConnections() {
        List<String> blocked = takeBlockedConnections();
        if (!blocked.isEmpty()) {
            throw new AssertionError("Blocked non-loopback connection attempts: " + blocked);
        }
    }

    @Override
    public void checkConnect(String host, int port) {
        checkLoopback(host, port);
    }

    @Override
    public void checkConnect(String host, int port, Object context) {
        checkLoopback(host, port);
    }

    private static void checkLoopback(String host, int port) {
        if (isLoopback(host)) {
            return;
        }
        String target = host + ":" + port;
        synchronized (LOCK) {
            BLOCKED.add(target);
        }
        throw new SecurityException("servicebus-lite Java suite blocked non-loopback connection to " + target);
    }

    private static boolean isLoopback(String host) {
        if (host == null) {
            return false;
        }
        String value = host.trim().toLowerCase(Locale.ROOT);
        if (value.startsWith("[") && value.endsWith("]")) {
            value = value.substring(1, value.length() - 1);
        }
        return value.equals("localhost")
                || value.endsWith(".localhost")
                || value.equals("::1")
                || value.equals("0:0:0:0:0:0:0:1")
                || value.matches("127(?:\\.\\d{1,3}){3}");
    }

    @Override
    public void checkPermission(Permission permission) {
        // Allow everything except non-loopback network connects.
    }

    @Override
    public void checkPermission(Permission permission, Object context) {
        // Allow everything except non-loopback network connects.
    }
}
