# Container Explorer design

The opt-in Explorer image co-locates the Native AOT broker, managed Explorer,
and read-only MCP executable. A small PID 1 starts and supervises both services,
forwards shutdown, and fails the container if a service exits. Explorer retries
startup briefly while the broker creates its private channel. The broker always
enables that channel in this image; the regular image is unchanged.

Both services run under UID 1654 with the same home and IPC namespace. The
existing current-user pipe, capability descriptor, handshake and request limits
are unchanged. MCP is launched on demand with `docker exec -i`, not a network
server. Docker access and same-user processes are trusted, including any process
able to read the descriptor; the capability is not a boundary between them.

Explorer binds container interfaces for port publishing, but preserves its
loopback Host, exact Origin, antiforgery, WebSocket and response protections.
These protect against web origins and DNS rebinding, not a network peer that can
forge headers. Publish to host loopback only, use a trusted container network,
and use synthetic data. Do not expose the image to untrusted clients.

Alternatives: a host-process broker and Explorer already work without Docker;
a sidecar cannot share the existing private channel across container boundaries.
An authenticated TCP channel would need a per-run secret, explicit network
scope, replay/lifecycle design and careful handling of hostile peers. It is not
implemented here; no unauthenticated remote management transport is added.
Aspire may opt into this image with `WithManagementUi()` and publish its UI
endpoint on loopback; ordinary container resources stay headless.
