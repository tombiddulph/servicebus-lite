# Browser safety acceptance tests

Verification fixtures and acceptance matrix for the rules documented in [docs/browser-safety.md](../../docs/browser-safety.md).

## Running the fixtures

Run [requests.json](requests.json) against a disposable broker:

- Execute `ready` in both UI-enabled and UI-disabled modes, and `disabled` with Explorer off. All other groups require the corresponding feature enabled.
- Connect to `http://127.0.0.1:5300`, Docker mapped port `15300` ([docs/docker.md](../../docs/docker.md)), or the first Aspire endpoint (`http://localhost:15401` in the fixture examples; see [docs/aspire-dashboard.md](../../docs/aspire-dashboard.md)).
- Override request headers exactly as listed while keeping the TCP target fixed (including for forged `Host` cases). Disable HTTP redirects. `status` lists acceptable status codes.
- Substitute a real `POST` path for `{command}`, a valid serialised JSON payload for `{json}`, fresh `{cookie}`/`{proof}` values (matching the antiforgery header name), and a URL-encoded fresh `connectionToken` from `negotiate` for each WebSocket upgrade.
- Run each positive control first and reset broker state between cases.

## Acceptance matrix

| Check | Positive control | Negative case and required result |
| --- | --- | --- |
| Compatibility | `/health` returns `503` before AMQP starts and `200` after; SDK CRUD on queue `explorer` and send/receive work during reconnect | Disabled `/$explorer` prefix returns `404`/`405` (including `PUT`/`DELETE`). Root `/_blazor/negotiate` never negotiates. No route accidentally creates an Atom entity. |
| Host and DNS | Shell, static assets, deep links, and `/namespace` load on each reachable loopback name | Connect to loopback with a foreign `Host` + matching foreign `Origin`, then with no `Origin`: reject both before data or redirect. Repeat on Atom routes and with spoofed `Forwarded`/`X-Forwarded-*` headers. |
| Docker and Aspire | Open via mapped host port or resolved Aspire link; negotiate and reconnect | Swap port, scheme, or loopback spelling in `Origin`, or send a sibling resource's `Host` **and** `Origin` to the first listener. Reject with no cross-resource data. |
| JSON API | Valid command succeeds once; reads and peeks leave delivery state unchanged | From a second local origin, attempt CORS preflight, simple form `POST`, and credentialed `fetch`: no CORS grant and no mutation. Repeat with missing `Origin`, swapped cookies, invalid token, wrong `Content-Type`, and malformed JSON. |
| Blazor / SignalR | Negotiate `200`, WebSocket upgrade `101` on HTTP/1.1, circuit establishes and reconnects | Foreign or missing `Origin` fails even with a valid `connectionToken`: no upgrade, circuit allocation, or dispatch. Repeat without negotiation and on enabled fallbacks. |
| Framing and cache | Shell sends CSP `frame-ancestors 'none'` and `X-Frame-Options: DENY`; sensitive pages, API responses, negotiation, and errors send `Cache-Control: no-store` | Framing from a second origin is blocked by the browser. Navigating Back to a deleted message and refreshing exposes no stale body from cache or storage. |
| Inert content | Seed body, property, and DLQ reason with `<img src=/probe onerror=alert(1)>`, `</script>`, XML with an external entity, malformed JSON, and binary `00 ff` | Render inert text or bounded base64 with `X-Content-Type-Options: nosniff`. No HTML execution, external XML resolution, probe requests, or producer-chosen media types. |
| Size limits | Requests just below and at 256 KiB succeed (accounting for JSON/base64 overhead) | Reject HTTP bodies over 256 KiB with `413` (including streamed bodies). Enforce the encoded AMQP limit separately without raising the global hub limit. |
| Redaction | Put a unique synthetic marker in a message body; inspect detail, validation, and busy responses | No lock tokens on peek. No marker, body, properties, credentials, or lock tokens in URLs, logs, traces, error payloads, or persistent browser storage. Hub query tokens and antiforgery proof are redacted from request logs. |

After every negative test, verify via the SDK that entities, message counts, delivery counts, and locks are unchanged on both in-memory and SQLite storage. A browser CORS error alone does not prove the server rejected the write.
