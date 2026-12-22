# Security policy

## Report a vulnerability privately

On the repository’s GitHub page, choose **Security → Report a vulnerability**.
Keep suspected vulnerabilities out of public issues, discussions and pull requests.
If the button is missing, keep the details private until reporting is available.
Maintainers must enable GitHub private vulnerability reporting when the repository
becomes public and verify that the button appears.

Include the affected version or commit, operating system, configuration, impact
and minimal steps to reproduce on a disposable local instance. Use synthetic
data and dummy credentials only, even in private reports. Omit real connection
strings, keys, tokens, message bodies, database files and raw traces.

## Local safety limits

servicebus-lite is a development preview for trusted local testing. Keep it off
public and shared networks. It provides no production security or availability
guarantees.

- AMQP listens on `127.0.0.1:5672` by default. TLS and SAS validation are off;
  the emulator accepts development credentials without checking them.
- HTTP administration listens on `127.0.0.1:5300` by default. It remains
  plaintext and unauthenticated even with AMQP security enabled. Anyone who
  can reach it can change or delete data. Set `SERVICEBUSLITE_UI_ENABLED=false`
  to disable Explorer and its JSON API.
- Keep host ports bound to loopback, including when [using Docker](docs/docker.md).
  Avoid tunnels and port forwarding to other machines.
- Storage defaults to memory. If you enable SQLite, use a disposable directory
  and treat the database and sidecar files as message data.
