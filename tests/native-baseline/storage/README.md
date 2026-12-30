# Previous-broker SQLite baseline fixture (#62)

`fixture.cs` is a standalone .NET 11 file-based app that creates a disposable
synthetic previous-broker SQLite database through public `ServiceBusLite.Broker`
APIs (`MessageQueue`, `Message`, `QueueOptions`, `ReceiveMode`, `SettlementResult`,
`Inspect`), closes it, reopens it, and verifies recovery without referencing the
host, transport, or an AMQP codec library. It uses the current Broker project.
For a cross-version test, use the [published restart probe](../../native/README.md)
with the previous broker built from `fee79f6`.

The payloads are hand-written AMQP 1.0 message sections (Properties,
ApplicationProperties, and Data); no `.NET AMQP` package is referenced. Existing
Broker tests (`DurableMessageQueueTests`, `SqliteQueueStoreTests`,
`DuplicateDetectionTests`, `SchedulerSnapshotTests`) and conformance restart tests
already exercise in-process durability. This fixture adds a separate on-disk
baseline artifact, at-rest SQLite BLOB-type checks, and a manifest for later
native-process handoff.

## Run

```sh
dotnet run --file tests/native-baseline/storage/fixture.cs -c Release
```

With no arguments the app creates a temporary database and manifest, generates
the previous-broker state, reopens and verifies it, prints `PASS` lines, and
removes the temporary directory. It checks:

- **Wire BLOB fidelity:** four active messages (text, all byte values, empty,
  and 64 KiB) plus typed user properties. Before reopening it asserts
  `PRAGMA integrity_check` is `ok`, every stored payload (`queue_message_payloads.payload`,
  or legacy inline `queue_messages.payload`) has `typeof(payload) = 'blob'`,
  and every stored byte matches the expected AMQP wire envelope. After reopening
  it checks `Inspect`, `Peek`, receive-and-delete, metadata, property types, and
  payload isolation.
- **Locks:** two peek-locked messages survive reopen. One completes with its
  persisted lock token (and rejects token reuse); the other expires exactly at
  its 30 s deadline, rejects the old token with `LockLost`, and redelivers once
  with delivery count 2 and a new token.
- **Schedule:** a message scheduled at +300 s stays hidden and `Scheduled` after
  reopen, activates exactly at the deadline, keeps its sequence and bytes, and
  completes.
- **Duplicates:** persisted duplicate history rejects the same `MessageId` after
  reopen and at one tick before the 600 s boundary, then accepts it at the
  boundary; both messages retain their wire BLOBs.

## Keep a database for the new broker

Generate without verifying (refuses to overwrite existing files; closes cleanly
and leaves the previous-broker state untouched):

```sh
dotnet run --file tests/native-baseline/storage/fixture.cs -c Release -- \
  --generate /tmp/sbl-native62/queues.db
```

This writes `queues.db` and `queues.db.manifest.json` (version, baseline commit,
base clock, timings, persisted lock tokens, sequences, payload lengths/SHA-256s,
and base64 payloads). A later native-broker test can open a copy of the database,
observing the same stopped-broker backup rule for any `-wal`/`-shm` sidecars, and
use the manifest to assert recovery, wire BLOB bytes, and settlement. The fixed
base clock is `2026-01-01T00:00:00Z`, lock duration 30 s, schedule delay 300 s,
and duplicate window 600 s.

`--verify PATH [--manifest PATH]` reopens and checks a disposable copy using the
unchanged Broker APIs; it mutates the copy by completing, consuming, and
activating messages. The manifest defaults to `PATH.manifest.json`. Do not run it
on the kept original.

## Known gaps

- Covers queues only: no session state, topics/subscriptions, DLQ, forwarding, or
  transactions in the generated corpus (existing tests cover those paths).
- Does not inject corruption, truncate files, fail an incompatible schema before
  write, or kill a process with uncommitted WAL state. Generation closes cleanly;
  abrupt native-process exit, WAL sidecar restore, and corruption rejection remain
  required native integration checks.
- Does not verify the native `libe_sqlite3` asset, RID/architecture packaging, or
  the published native executable.
- Does not deliver stored messages through the new listener/codec or an external
  SDK; those handcrafted wire payloads are intentionally not decoded by this
  fixture. Add the external process/SDK delivery gate when #53/#54 integrate.
- Generates a synthetic database from the unchanged `fee79f6` Broker code; it is
  not a captured binary from a packaged previous preview release.
