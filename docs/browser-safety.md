# Local browser trust boundary

The system has two separate HTTP listeners with different jobs:

- The **headless broker** serves `/health`, Atom XML, optional Prometheus
  `/metrics`, and SDK administration on its administration port (`5300` by
  default). It never serves Explorer or its JSON API; `/$explorer` always
  returns `404`.
- The **separate managed Explorer host** serves the offline Blazor shell, deep
  links, static assets, SignalR hub, `/health`, and the [JSON API](management-api.md)
  on its own loopback port (`5301` by default). It reaches the broker only
  through the opt-in private per-user local management channel.

Because Explorer can create/delete entities and receive, settle, or delete
messages, run it only where every process able to reach the listener is trusted.
Browser-facing controls protect against untrusted web pages (CSRF forms,
cross-origin sockets, framing, DNS rebinding, and malicious message payloads
rendered in the inspector). **Host and Origin checks do not authenticate local
clients:** any local process or reachable peer can forge headers or connect via
the SDK, and processes running as the same OS user can use the local channel.
Use synthetic data only (see [SECURITY.md](../SECURITY.md)).

## Launch policy

| Component | Default | Explicit control |
| --- | --- | --- |
| Headless broker (Docker image, .NET tool, `src/ServiceBusLite.Native`, Testing, Aspire) | Always headless | Serves AMQP, `/health`, Atom administration, and optional `/metrics`; `/$explorer` is always `404`; `SERVICEBUSLITE_UI_ENABLED=true` fails startup |
| Broker local management channel | Off | `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` opts into the private per-user channel for a separately managed Explorer (`SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` optionally isolates concurrent same-user instances) |
| Separate Explorer host (portable ZIP or `src/ServiceBusLite.Explorer.Host`) | Not running unless started | Serves Explorer and its JSON API on `127.0.0.1:5301` (`SERVICEBUSLITE_EXPLORER_PORT` changes the port; `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` selects a scoped broker instance); fails startup if the broker channel is unavailable; stop the process to remove the UI and API |
| Prometheus `/metrics` scrape (broker) | Off | `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` enables only `/metrics` (same broker authority/origin checks apply) |

Stopping the Explorer host removes the shell, deep links, static assets, JSON
API, SignalR negotiation, and hub together while leaving `/health`, AMQP, and SDK
Atom administration working. Explorer opt-in is never inferred from port
mappings, forwarded headers, or dashboard links. When `/metrics` is disabled, a
queue named `metrics` keeps its normal Atom route.

## Request checks

- **Authority first:** Validate `Host` (HTTP/2 `:authority`) before serving
  assets, redirecting, or dispatching. Both listeners allow only literal
  `localhost` (case-insensitive), `127.0.0.1`, or `[::1]` when IPv6 is bound
  (the Explorer host binds loopback only). The broker additionally accepts a
  configured `SERVICEBUSLITE_ADMIN_ALIAS` for headerless SDK Atom requests from
  another container network. Reject malformed or duplicate headers, suffixes,
  trailing dots, alternative IP encodings, and non-loopback DNS names even if
  they resolve to loopback. Ignore untrusted `Forwarded` and `X-Forwarded-*`
  headers.
- **Exact origin matching:** On Explorer, match scheme, host, and effective port
  against the validated loopback listener on every write and connection
  (including reconnects). Reject foreign, `null`, malformed, or duplicate
  `Origin` headers and keep CORS disabled. Navigation and reads may omit
  `Origin`, and `GET` requests or deep links never mutate state. If
  `SERVICEBUSLITE_EXPLORER_ORIGIN` is set, accept only that exact
  `http(s)://localhost:<port>` or `http(s)://127.0.0.1:<port>` origin matching
  the listener scheme.
- **Route isolation:** The broker reserves `/$explorer`, returns `404`, and keeps
  `/explorer` and `/$Resources/queues` on the Atom catch-all. Explorer maps its
  shell, routing, fallback, `_framework`, `_content`, `_blazor`, and `/api/v1`
  only beneath its `/$explorer` prefix. Reject unknown API/hub paths and
  unsupported methods without falling back to the shell or XML. Apply the same
  checks after Kestrel path normalisation and reject ambiguous separators or
  double encoding.
- **Atom protection:** Validate Atom authorities against DNS rebinding (allowing
  the configured SDK-only alias), reject writes carrying browser `Origin` or
  `Sec-Fetch-*` headers, and keep headerless SDK XML requests working without
  antiforgery tokens. Explorer routes are never registered on the broker.
- **JSON commands (Explorer):** Require matching `Origin`, `application/json`
  (optional UTF-8 charset), and a validated ASP.NET Core antiforgery header
  paired with its cookie from a same-origin `no-store` bootstrap. Reject missing
  or mismatched proof before invoking services, and validate targets, ownership,
  and delete confirmations server-side on every transport.
- **SignalR and Blazor circuits (Explorer):** Require matching HTTP(S) `Origin`
  on negotiation `POST`, WebSocket upgrades (including direct upgrades,
  reconnects, and HTTP/2 extended `CONNECT`), and any enabled transport fallbacks
  (require `Sec-Fetch-Site: same-origin` for originless polls or disable that
  fallback). JSON command headers do not apply to hub traffic.
- **Framing, caching, and inert content:** Serve the Explorer shell with CSP
  `frame-ancestors 'none'` and `X-Frame-Options: DENY`, send `Cache-Control:
  no-store` on sensitive pages, API responses, negotiation, and errors, set
  `X-Content-Type-Options: nosniff`, and render message content as inert text or
  bounded base64 without echoing bodies or lock tokens into URLs, logs, traces,
  or browser storage.
- **Private local channel:** By default, the broker channel uses the .NET named
  pipe `ServiceBusLite.Broker.Management.v1` (`management-v1.json`) with
  `PipeOptions.CurrentUserOnly`, or `sbl.mgmt.v1.<instance>`
  (`management-v1.<instance>.json`) when `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`
  (1 to 24 ASCII letters, digits, or internal hyphens) is set on both broker and
  Explorer. A per-process capability is published only in the current user's
  local descriptor file; protocol version 1 is negotiated with bounded
  capabilities and time-limited requests. It is not a browser endpoint, does not
  trust loopback headers, and is not exposed under `/$explorer`. The capability
  and pipe restrict access to the same OS user and namespace; they are not an
  authentication boundary between processes running as that user. One broker is
  active per channel instance per user, and pipes cannot cross container
  boundaries (see [management-ui.md](management-ui.md) and
  [aspire.md](aspire.md)).

## Mapped endpoints and container limits

The optional bundled Explorer image listens on container interfaces so Docker
can publish its UI. Publish port 5301 on host loopback only, and use a trusted
container network: Host and Origin checks are browser protections, not peer
authentication. See [management-ui.md](management-ui.md#bundled-docker-image).

- **[Docker](docker.md):** Publish AMQP and administration ports on host
  loopback only. With `-p 127.0.0.1:15300:5300`, the broker administration
  listener accepts the mapped loopback authority `Host: 127.0.0.1:15300` for
  SDK Atom traffic; `0.0.0.0`, container DNS names without the explicit alias,
  and `host.docker.internal` are rejected as browser hosts. The image is
  default image is headless and never serves Explorer or the JSON API. The
  per-user local management channel does not cross the container boundary;
  the optional bundled image runs Explorer in the broker's namespace.
- **Aspire:** The named pipe cannot reach a host Explorer across the container
  boundary; the opt-in bundled image runs both in the container. On host-process
  [`AddServiceBusLiteTool`](aspire-tool.md) resources,
  `.WithManagementUi(true, explorerPath)` scopes an isolated
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` channel and pins
  `SERVICEBUSLITE_EXPLORER_ORIGIN` on the companion Explorer host. See
  [Aspire hosting](aspire.md).
- **Standalone Explorer host:** `SERVICEBUSLITE_EXPLORER_ORIGIN` accepts
  `http://localhost:<port>` or `http://127.0.0.1:<port>` (or the matching
  `https://` scheme when [HTTPS is enabled](https.md) for Explorer). The
  listener does not accept wildcard, container-DNS, or forwarded-host
  authorities. The legacy `SERVICEBUSLITE_UI_ORIGIN` fallback is read only when
  the new variable is absent.

## Verification

See [tests/browser-safety/README.md](../tests/browser-safety/README.md) for the
request fixtures and acceptance matrix.
