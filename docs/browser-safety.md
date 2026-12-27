# Browser safety

Service Bus Lite separates its two HTTP listeners:

- **Broker administration (`127.0.0.1:5300`):** Serves `/health`, SDK Atom XML, and optional `/metrics`. Always returns `404` for `/$explorer`.
- **Explorer host (`127.0.0.1:5301`):** Serves the offline Blazor UI, SignalR hub, [local JSON API](management-api.md), and `/health`. Reaches the broker only over the opt-in [local management channel](configuration.md#local-management-channel).

Because Explorer can create or delete entities and settle or delete messages, run it only on a trusted machine with synthetic data ([SECURITY.md](../SECURITY.md)). Browser controls defend against untrusted web pages (CSRF, cross-origin sockets, framing, DNS rebinding, and malicious payloads) — **Host and Origin checks do not authenticate local processes or network peers**.

## Launch policy

| Component | Default | Control |
| --- | --- | --- |
| Headless broker | Always headless | `/$explorer` returns `404`; `SERVICEBUSLITE_UI_ENABLED=true` fails startup. |
| Local management channel | Off | Opt in with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` (and optional `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`). |
| Explorer host | Stopped | Start separately on port `5301` (`SERVICEBUSLITE_EXPLORER_PORT`); fails startup if the broker channel is unavailable. Stopping it removes the UI, SignalR hub, and JSON API together. |
| Prometheus `/metrics` | Off | `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` (when off, a queue named `metrics` keeps its normal Atom route). |

## Request protections

- **Host / `:authority` validation:** Both listeners allow only literal `localhost`, `127.0.0.1`, or `[::1]` (when IPv6 is bound). The broker also accepts a configured `SERVICEBUSLITE_ADMIN_ALIAS` for headerless container-to-container SDK Atom calls. Malformed/duplicate headers, suffixes, alternative IP encodings, non-loopback DNS names, and `Forwarded` / `X-Forwarded-*` headers are rejected or ignored.
- **Exact Origin matching:** Explorer checks scheme, host, and effective port on every write, SignalR negotiation, WebSocket upgrade, and reconnect (CORS stays disabled). If `SERVICEBUSLITE_EXPLORER_ORIGIN` is set, only that exact `http(s)://localhost:<port>` or `http(s)://127.0.0.1:<port>` origin is accepted (falls back to `SERVICEBUSLITE_UI_ORIGIN` when unset).
- **Route isolation:** Explorer serves its shell, assets, hub, and `/api/v1` strictly under `/$explorer` after path normalisation, rejecting unknown routes, unsupported methods, ambiguous separators, and double encoding.
- **Atom protection:** Broker Atom endpoints reject writes carrying browser `Origin` or `Sec-Fetch-*` headers while keeping headerless SDK requests working.
- **Antiforgery:** Explorer JSON commands require matching `Origin`, `application/json`, and a validated ASP.NET Core antiforgery header paired with its cookie.
- **Framing, caching, and inert content:** Explorer sends `Content-Security-Policy: frame-ancestors 'none'`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, and `Cache-Control: no-store`. Message bodies render as inert text or bounded base64 and are never echoed into URLs, logs, traces, or browser storage.

## Container limits

- **Default [Docker](docker.md) image:** Headless; never serves Explorer. Publish AMQP and admin ports to `127.0.0.1` only (`Host: 127.0.0.1:<port>` is accepted for mapped SDK Atom ports; `0.0.0.0` and `host.docker.internal` are rejected).
- **Bundled Explorer image:** Listens on container interfaces for Docker port forwarding. Publish port `5301` to host loopback only and use a trusted Docker network — other containers on the same network can forge Host and Origin headers.
- **[Aspire](aspire.md):** Container brokers use the bundled image when `.WithManagementUi()` is enabled; host-process [`AddServiceBusLiteTool`](aspire-tool.md) resources scope an isolated management instance and pin `SERVICEBUSLITE_EXPLORER_ORIGIN`.

See [tests/browser-safety/README.md](../tests/browser-safety/README.md) for the request fixtures and acceptance matrix.
