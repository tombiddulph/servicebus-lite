# What's next

`servicebus-lite` is in development preview. Core messaging, sessions, local
transactions, duplicate detection, auto-forwarding, SQLite persistence, offline
Explorer, and Aspire 17 integration are implemented. See [scope](scope.md) for
the full feature matrix and [compatibility](compatibility.md) for tested SDKs
and platforms.

## Current focus

- Maintaining pinned SDK coverage (.NET, Python, JavaScript, Java, Go, Rust) and
  framework probes (Aspire, MassTransit, Azure Functions, Testcontainers).
- Keeping startup, memory, and local administration performance measured when
  storage or packaging changes (see [benchmarks](../tests/benchmarks/README.md)
  and the [R2R/Native AOT report](maintainers/startup-packaging.md)).
- Expanding optional differential checks and macOS Playwright shortcut parity
  (native Linux ARM64, Apple Silicon host checks, and Docker Desktop `linux/arm64`
  lanes are verified; see [ARM64 notes](maintainers/arm64.md)).

## Open release-readiness checks

- **Explorer accessibility:** manual screen-reader, native contrast theme, and
  browser zoom checks ([explorer-accessibility.md](maintainers/explorer-accessibility.md)).
- **Differential reference runs:** opt-in comparisons against authorised,
  dedicated Azure and Microsoft emulator targets
  ([differential-conformance.md](maintainers/differential-conformance.md)).
- **Ongoing release sign-off:** release evidence, licensing, third-party notice
  review, and separate release-owner approval for each registry before promoting
  new previews or a stable release
  ([release-runbook.md](maintainers/release-runbook.md)).
