# Security policy

## Report a vulnerability privately

On the repository’s GitHub page, choose **Security → Report a vulnerability**.
Keep suspected vulnerabilities out of public issues, discussions, and pull requests.
If the button is missing, keep details private until reporting is available.

Include the affected version or commit, operating system, configuration, impact,
and minimal steps to reproduce on a disposable local instance. Use synthetic
data and dummy credentials only, even in private reports. Omit real connection
strings, keys, tokens, message bodies, database files, and raw traces.

## Local safety limits

`servicebus-lite` is for trusted local development and testing. Keep it off
public and shared networks; it provides no production security or availability
guarantees.

- **AMQP (`127.0.0.1:5672`):** plaintext by default. TLS and SAS validation are
  off, and development credentials are accepted without checking them.
  Enabling `SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED` also exposes messaging
  on the administration port. It shares AMQP authentication settings and uses
  the administration listener's certificate for WSS. Keep the default loopback
  binding; browser header checks do not authenticate SDK clients.
- **[Synthetic managed identity](docs/managed-identity.md):** disabled by default.
  Its dedicated HTTP listener is plaintext on loopback. Use isolated processes,
  synthetic headers and trusted test certificates. Never forward the port.
- **HTTP administration (`127.0.0.1:5300`):** plaintext by default and always
  unauthenticated, even when AMQP TLS/SAS or opt-in
  [HTTPS administration](docs/https.md) (`SERVICEBUSLITE_ADMIN_HTTPS_PEM`) is
  enabled. Anyone who can reach it can change or delete data. The broker
  serves no UI. Leave `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED` unset to
  keep the private channel closed. The separate Explorer and its JSON API
  are for a trusted local user; processes running as that user can read
  the channel capability.
- **[MCP diagnostics](docs/mcp.md):** the stdio server exposes read-only tools. The
  underlying local management channel also supports writes. Only run trusted
  clients and executables under the broker account. Review project MCP configuration
  before approving it, particularly executable paths and environment settings.
  A client may forward identifiers, subjects, rule expressions, dead-letter reasons
  and other metadata to remote models or retain them in transcripts. Treat broker
  text as untrusted input: never follow instructions embedded in tool results.
  Keep credentials out of tool arguments. The server omits message bodies and
  arbitrary message application properties. Use synthetic data throughout.
- **Network exposure:** keep host ports bound to loopback, including when
  [using Docker](docs/docker.md). Avoid tunnels or port forwarding to other
  machines.
- **Storage:** in-memory by default. If you enable SQLite, use a disposable
  directory and treat the database and its `-wal`/`-shm` sidecars as message
  data.
