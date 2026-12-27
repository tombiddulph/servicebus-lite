# What's next

[0.2.0](release-notes/0.2.0.md) is the current stable release.
[0.1.1](release-notes/0.1.1.md) added the standalone Apple Silicon macOS broker,
so [standalone brokers](native-binaries.md) are available for Windows, Linux and
macOS.
Core messaging, sessions, local
transactions, duplicate detection, auto-forwarding, SQLite persistence, the
headless Native AOT broker, the separate managed offline Explorer host, and
Aspire 17 integration are implemented. See [scope](scope.md) for the full
feature matrix and [compatibility](compatibility.md) for tested SDKs and
platforms.

## Current focus

- Maintaining pinned SDK coverage (.NET, Python, JavaScript, Java, Go, Rust) and
  framework probes (Aspire, MassTransit, Azure Functions, Testcontainers).
- Keeping startup, memory, and local administration performance measured when
  storage or packaging changes (see [benchmarks](../tests/benchmarks/README.md)).
- Expanding optional differential checks and platform-specific host checks
  (native Linux runners and Docker Desktop Linux VMs; see
  [ARM64 notes](maintainers/arm64.md)).

## Checks for future releases

- **Explorer accessibility:** manual screen-reader, native contrast theme, and
  browser zoom checks ([explorer-accessibility.md](maintainers/explorer-accessibility.md)).
- **Differential reference runs:** opt-in comparisons against authorised,
  dedicated Azure and Microsoft emulator targets
  ([differential-conformance.md](maintainers/differential-conformance.md)).
- **Ongoing release sign-off:** release evidence, licensing, third-party notice
  review, and separate release-owner approval for each registry before promoting
  new previews or a stable release
  ([release-runbook.md](maintainers/release-runbook.md)).
