# Local browser trust boundary

Kestrel serves `/health`, Atom XML, optional Prometheus `/metrics`, and optional Explorer UI and [JSON API](management-api.md) routes. Because Explorer can create/delete entities and receive, settle, or delete messages, run it only where every process able to reach the broker is trusted.

Browser-facing controls protect against untrusted web pages (CSRF forms, cross-origin sockets, framing, DNS rebinding, and malicious message payloads rendered in the inspector). **Host and Origin checks do not authenticate local clients:** any local process or reachable peer can forge headers or connect via the SDK. Use synthetic data only (see [SECURITY.md](../SECURITY.md)).

## Launch policy

| Host mode | Default | Explicit override |
| --- | --- | --- |
| Standalone executable or .NET tool on loopback | Explorer on | `SERVICEBUSLITE_UI_ENABLED=false` disables it |
| Wildcard bind (including `SERVICEBUSLITE_CONTAINER_BIND=true`) | Explorer off | `SERVICEBUSLITE_UI_ENABLED=true` opts in and logs a warning |
| Admin-only host without a management service | Explorer off | Explorer routes are never registered |
| Prometheus `/metrics` scrape | Off | `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` enables only `/metrics` (same request checks apply) |

Disabling Explorer removes the shell, deep links, static assets, JSON API, SignalR negotiation, and hub together while leaving `/health`, AMQP, and SDK Atom administration working. Opt-in is never inferred from port mappings, forwarded headers, or dashboard links. When `/metrics` is disabled, a queue named `metrics` keeps its normal Atom route.

## Request checks

- **Authority first:** Validate `Host` (HTTP/2 `:authority`) before serving assets, redirecting, or dispatching. Allow only literal `localhost` (case-insensitive), `127.0.0.1`, or `[::1]` (when IPv6 is bound) on the browser-facing port. Reject malformed or duplicate headers, suffixes, trailing dots, alternative IP encodings, and non-loopback DNS names even if they resolve to loopback. Ignore untrusted `Forwarded` and `X-Forwarded-*` headers.
- **Exact origin matching:** Match scheme, host, and effective port against the validated public endpoint on every write and connection (including reconnects). Reject foreign, `null`, malformed, or duplicate `Origin` headers and keep CORS disabled. Navigation and reads may omit `Origin`, and `GET` requests or deep links never mutate state.
- **Route isolation:** Reserve `/$explorer` ahead of `QueueAdministrationServer`'s Atom catch-all and scope Blazor routing, fallback, `_framework`, `_content`, `_blazor`, and `/api/v1` beneath it. Reject unknown API/hub paths and unsupported methods without falling back to the shell or XML. Apply the same checks after Kestrel path normalisation and reject ambiguous separators or double encoding.
- **Atom protection:** Even with Explorer disabled, `/explorer` and `/$Resources/queues` stay on Atom. Validate Atom authorities against DNS rebinding (allowing configured SDK-only aliases), reject writes carrying browser `Origin` or `Sec-Fetch-*` headers, and keep headerless SDK XML requests working without antiforgery tokens.
- **JSON commands:** Require matching `Origin`, `application/json` (optional UTF-8 charset), and a validated ASP.NET Core antiforgery header paired with its cookie from a same-origin `no-store` bootstrap. Reject missing or mismatched proof before invoking services, and validate targets, ownership, and delete confirmations server-side on every transport.
- **SignalR and Blazor circuits:** Require matching HTTP(S) `Origin` on negotiation `POST`, WebSocket upgrades (including direct upgrades, reconnects, and HTTP/2 extended `CONNECT`), and any enabled transport fallbacks (require `Sec-Fetch-Site: same-origin` for originless polls or disable that fallback). JSON command headers do not apply to hub traffic.
- **Framing, caching, and inert content:** Serve the shell with CSP `frame-ancestors 'none'` and `X-Frame-Options: DENY`, send `Cache-Control: no-store` on sensitive pages, API responses, negotiation, and errors, set `X-Content-Type-Options: nosniff`, and render message content as inert text or bounded base64 without echoing bodies or lock tokens into URLs, logs, traces, or browser storage.

## Mapped endpoints

- **[Docker](docker.md):** Publish AMQP and admin ports on host loopback only. With `-p 127.0.0.1:15300:5300`, Explorer accepts `Host: 127.0.0.1:15300` with `Origin: http://127.0.0.1:15300` based on the validated external authority (never reconstructing origin from the container's internal port). `0.0.0.0`, container DNS names, and `host.docker.internal` are rejected as browser hosts.
- **Aspire:** [`.WithManagementUi()`](aspire-dashboard.md) sets `SERVICEBUSLITE_UI_ORIGIN` to `http://localhost:<allocated-port>` and exposes a dashboard link. Only that exact host and port are accepted; the dashboard origin, sibling AppHost ports, and SDK-only container aliases are rejected. Outside Aspire, `SERVICEBUSLITE_UI_ORIGIN` accepts `http://localhost:<port>` or `http://127.0.0.1:<port>` (or `https://` with matching scheme when [HTTPS administration](https.md) is enabled).

## Verification

See [tests/browser-safety/README.md](../tests/browser-safety/README.md) for the request fixtures and acceptance matrix.
