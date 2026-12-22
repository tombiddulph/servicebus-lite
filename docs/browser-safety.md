# Local browser trust boundary

Kestrel serves `/health`, Atom XML, optional `/metrics` Prometheus text and optional Explorer and [JSON command](management-api.md) routes. Explorer can create and delete entities, receive, settle and remove messages. Use it only where every process that can reach the broker is trusted.

An unrelated page can submit a form, open a socket, frame Explorer or change its DNS answer to loopback. A producer can send markup that later appears in the inspector. Protect broker state, message contents and lock tokens. **Host and Origin checks do not authenticate clients.** Local processes and reachable peers can forge headers and use the SDK directly. Use synthetic data only; keep the plaintext listeners on trusted, isolated networks.

## Launch policy

| Host | Default | Explicit choice |
|---|---|---|
| Standalone executable or tool, loopback bind | Explorer on | `SERVICEBUSLITE_UI_ENABLED=false` disables it |
| Wildcard bind, including `SERVICEBUSLITE_CONTAINER_BIND=true` | Explorer off | Require `SERVICEBUSLITE_UI_ENABLED=true` and warn about exposure |
| Admin-only host without a management service | Off | Never register Explorer routes |
| Prometheus `/metrics` scrape | Off | `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` enables only `/metrics`; its request checks still apply |

Off removes the shell, deep links, assets, JSON, negotiation and hub together. Keep `/health`, AMQP and SDK administration available in both modes. Never infer opt-in from a port mapping, forwarded header or dashboard link. When disabled, `/metrics` remains an ordinary queue route so a queue named `metrics` still works.

## Request checks

1. **Authority first.** Validate `Host` (HTTP/2 `:authority`) before serving assets, redirecting or dispatching. Allow only literal `localhost` (case-insensitive), `127.0.0.1` or `[::1]` on the browser-facing port; IPv6 requires a reachable IPv6 endpoint. Reject malformed or multiple values, suffixes, trailing dots, alternative IP spellings and arbitrary names even if DNS resolves to loopback. Ignore untrusted `Forwarded` and `X-Forwarded-*`.
2. **Compare origins exactly.** Match scheme, host and effective port to the validated public endpoint for this request. Reject foreign, `null`, malformed or multiple origins; keep CORS off. A normal navigation or read may omit `Origin`. Never change state on GET or through a deep link. Apply these checks to each connection, including reconnects.
3. **Isolate routes.** Reserve the `/$explorer` segment before `QueueAdministrationServer`'s GET/PUT/DELETE Atom catch-all. Scope Blazor routing, fallback, `_framework`, `_content`, `_blazor` and `/api/v1` to that branch. Reject unknown API/hub paths and unsupported methods without serving the shell or trying XML. Apply the same gates to case and escaped variants after Kestrel normalization; reject ambiguous separators and double encoding.
4. **Protect Atom even with Explorer off.** Keep `/explorer` and `/$Resources/queues` on Atom. Validate its authorities against rebinding, including any explicit SDK-only service aliases. Reject writes carrying browser `Origin` or `Sec-Fetch-*` headers. Preserve SDK XML requests without browser headers or antiforgery tokens.
5. **JSON commands.** Require matching `Origin`, `application/json` (optional UTF-8 charset) and a validated ASP.NET Core antiforgery request token in a custom header paired with its cookie. Issue the pair on a same-origin, no-store bootstrap; scripts can obtain and submit the same pair. Reject missing/mismatched proof before invoking the service. Use framework antiforgery on form posts. Validate targets, ownership and destructive confirmations server-side on every transport.
6. **SignalR.** Require matching `Origin` on negotiation POST and on the WebSocket handshake itself, including direct upgrades and reconnects. Compare the browser's HTTP(S) origin, even for WS(S). Check HTTP/2 extended CONNECT too. CORS does not protect sockets. Preserve framework handshake and circuit protections; JSON command headers do not apply to hub traffic. Enforce the same boundary on fallback send, poll and disconnect; require `Sec-Fetch-Site: same-origin` for originless polls or disable that fallback.

### Mapped endpoints

- **[Docker](docker.md):** publish both ports on host loopback only. With `127.0.0.1:15300:5300`, accept `Host: 127.0.0.1:15300` with `Origin: http://127.0.0.1:15300`. Use the validated external authority, never the container socket port to reconstruct the origin. `0.0.0.0`, container DNS and `host.docker.internal` are not browser hosts.
- **Aspire:** [`.WithManagementUi()`](aspire-dashboard.md) sets `SERVICEBUSLITE_UI_ORIGIN` to `http://localhost:<allocated-port>` and exposes a dashboard link. The browser must use that exact host and port. The dashboard origin, another AppHost's port and the SDK-only container alias do not grant browser access. Outside Aspire, the same optional setting accepts `http://localhost:<port>` or `http://127.0.0.1:<port>`.

## Acceptance matrix

Use the [request fixtures](../tests/browser-safety/requests.json) against a disposable broker. Run `ready` in both modes and `disabled` with Explorer off. Other groups require the relevant feature enabled. Connect to `http://127.0.0.1:5300`, Docker port `15300`, or the first Aspire endpoint (`http://localhost:15401` in the example). Override headers as shown, keeping the connection target fixed even for forged Host. Disable redirects. `status` lists acceptable responses.

Use a real POST path for `{command}`, a valid serialized body for `{json}` and fresh `{cookie}`/`{proof}` values (adapt the header name). For each upgrade, URL-encode a fresh `connectionToken` from `negotiate`. Run the positive control first and reset the fixture between cases.

| Check | Positive control | Negative case and required result |
|---|---|---|
| Compatibility | `/health` 503 before AMQP, 200 after; SDK CRUD on `explorer`, send/receive during reconnect | Disabled prefix returns 404/405, including PUT/DELETE. Root `/_blazor/negotiate` never negotiates. No route creates an Atom entity by accident. |
| Host and DNS | Load shell, asset, deep link and namespace using each reachable loopback name | Connect to loopback with a foreign Host and matching foreign Origin, then omit Origin. Reject both before data or redirect. Repeat on Atom and with spoofed proxy headers. |
| Docker and Aspire | Open via mapped port or resolved resource link; negotiate and reconnect | Swap port, scheme or loopback spelling in Origin. Try the sibling resource's Host **and** Origin against the first listener. Reject; no cross-resource data. |
| JSON | Valid command succeeds once; read and peek leave delivery state unchanged | From a second local origin try preflight, simple form POST and credentialed fetch. No CORS grant or operation. Repeat with absent Origin, swapped cookies, invalid token, wrong media type and malformed JSON. |
| Blazor | Negotiate 200, upgrade 101 on HTTP/1.1, establish and reconnect a circuit | Foreign or missing Origin fails even with valid connection token. No upgrade, circuit allocation or event dispatch. Repeat without negotiation and on enabled fallbacks. |
| Framing and cache | Shell sends CSP `frame-ancestors 'none'` and `X-Frame-Options: DENY`; sensitive pages, API results, negotiation and errors send `Cache-Control: no-store` | Frame from a second site and verify browser refusal. Revisit a deleted message via Back and refresh; no stale body from cache or browser storage. |
| Content | Seed body, property and DLQ reason with `<img src=/probe onerror=alert(1)>`, `</script>`, XML with an external entity, malformed JSON and binary `00 ff` | Display inert text or bounded base64. No interpretation as HTML, external XML resolution, script execution or probe requests. Use `nosniff`; never serve inspector content with a producer-selected media type. |
| Limits | Test just below and at 256 KiB, counting JSON/base64 overhead | Reject HTTP bodies over 256 KiB (413, including streamed bodies). Enforce the encoded AMQP limit separately and keep the global hub limit unchanged. |
| Redaction | Put a unique synthetic marker in the body; inspect detail, validation and busy responses | No lock tokens on peek. No marker, body, properties, credentials or lock tokens in URLs, logs, traces, errors or persistent browser storage. Redact hub query tokens and antiforgery proof from request logs. |

For every denial, verify independently through the SDK that entities, message counts, delivery counts and locks are unchanged. Check both memory and SQLite. A browser CORS error alone says nothing about whether a write ran.
