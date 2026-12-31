# Roadmap

[0.3.0](release-notes/0.3.0.md) is the current stable release. Core messaging, sessions, local transactions, duplicate detection, auto-forwarding, SQLite persistence, Native AOT binaries (Windows, Linux, Apple Silicon macOS), the separate offline Explorer, read-only MCP server, and Aspire 17 integration are implemented.

See [Project scope](scope.md) for the feature matrix and [SDK compatibility](compatibility.md) for tested versions.

## Current focus

- Maintaining pinned SDK coverage (.NET, Python, JavaScript, Java, Go, Rust) and framework integrations (Aspire, MassTransit, Wolverine, Azure Functions, Testcontainers).
- Tracking startup, memory, and administration performance across releases ([benchmarks](../tests/benchmarks/README.md)).
- Expanding optional differential checks and ARM64 platform verification ([ARM64 notes](maintainers/arm64.md)).

## Ongoing release checks

- **Explorer accessibility:** Screen-reader, high-contrast, and browser zoom verification ([explorer-accessibility.md](maintainers/explorer-accessibility.md)).
- **Differential reference runs:** Opt-in comparisons against dedicated Azure and Microsoft emulator targets ([differential-conformance.md](maintainers/differential-conformance.md)).
- **Release sign-off:** Artefact verification, third-party notices, and per-registry promotion checks ([release-runbook.md](maintainers/release-runbook.md)).
