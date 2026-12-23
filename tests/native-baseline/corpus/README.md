# Legacy AMQP wire corpus

This directory holds a synthetic, deterministic corpus of AMQP 1.0 messages,
delivery states, batches and invalid inputs encoded by the baseline transport.

## Provenance

- Baseline commit: `fee79f6b4aacf7eb5200d68468ff7c7acf8690d4` (`src/ServiceBusLite/ServiceBusLite.csproj`
  references `AMQPNetLite` 2.5.5).
- Encoder: `AMQPNetLite` 2.5.5 from NuGet, used only to produce the reference wire bytes.
- SDK: .NET 11.0.101, pinned by the repository `global.json`.
- `LegacyCorpus.cs` is a single-file .NET 11 app (file-based `#:package` / `#:property` directives).
  It uses no Python and no project file.
- All payloads, identifiers and timestamps are synthetic. No broker state or external service is
  used.

## Files

- `LegacyCorpus.cs` - generator and verifier.
- `legacy-corpus.json` - schema `servicebus-lite/native-legacy-corpus/v1`, 63 cases.
- `run.sh` - wrapper for the two commands below.

Generate and verify against the checked-in JSON:

```bash
bash tests/native-baseline/corpus/run.sh write
bash tests/native-baseline/corpus/run.sh check
```

`check` (the default) regenerates the JSON in memory and fails with exit code 1 if it differs from
the committed file. Exit code 2 is a usage error. The first run needs the `AMQPNetLite` 2.5.5 package
from the NuGet cache or network.

## Verification

For every case `LegacyCorpus.cs`:

1. Encodes the input with `AMQPNetLite` 2.5.5.
2. Decodes the bytes with `AMQPNetLite` and compares the legacy object model with the expected canonical
   JSON.
3. Decodes the same bytes with `SpecReader`/`SpecMessage`, a small hand-written AMQP 1.0 reader in the
   same file that shares no code with `AMQPNetLite`, and compares its result with the same expected
   JSON.
4. Records the exact hex bytes and their SHA-256 hash, plus per-section bytes for message cases.
5. For action rewrites, asserts that listed sections are byte-for-byte unchanged from the source case.
6. Fails generation if any encoder/decoder disagreement or mismatch occurs.

Canonical JSON is typed rather than string-coerced: integers carry their AMQP type and a decimal
string value, floats carry IEEE bit patterns, binary/decimal values carry hex, timestamps carry epoch
milliseconds, UUIDs use lowercase RFC 4122 text, and maps/lists/described values keep their structure.
Absent header fields use AMQP spec defaults in the canonical form.

## Coverage

| Category | Cases | What is covered |
| --- | --- | --- |
| `message-id` | 8 | string, numeric-looking string, ulong, ulong max/2^53+1, uuid, binary, absent and explicit-null IDs |
| `management` | 10 | peek request/response, 204, 404 `errorCondition`, 410 lock lost, receive-by-sequence lock token, schedule sequence list, renewal timestamp, disabled entity, CBS no-body reply |
| `dead-letter` | 2 | DLQ reason/description with sequence and enqueue annotations; reason only |
| `action` | 7 | accepted, released, rejected (empty, dead-letter info, lock lost), modified (failed/undeliverable) |
| `action-rewrite` | 4 | dead-letter metadata addition and scheduled annotation removal with unchanged section checks |
| `property-width` | 7 | every integer width min/max/compact, boolean, char, float/double including non-finite, strings, symbols, timestamps, binary, uuid, decimal32/64/128, null, nested list/map |
| `body` | 8 | data single/multiple/empty, amqp-value string/binary/null, amqp-sequence, no body section |
| `annotations` | 3 | full header, delivery annotations and footer, service message annotations |
| `described` | 4 | unknown symbol and ulong descriptors in application properties, message annotations and amqp-value body |
| `batch` | 5 | mixed three-message batch, single-data batch, empty section, truncated inner message, trailing byte |
| `malformed` | 3 | truncated body section, truncated property section, unknown described section descriptor |
| `size` | 2 | exact 256 KiB message and one byte over, with hex omitted from JSON but length/SHA-256 retained |

Batch payloads are sequences of data sections whose binaries are complete AMQP messages, matching
`BatchedMessageFormat` (`0x80013700`). The message format is a transfer property and is therefore not
part of the encoded message bytes. Invalid batch cases assert rejection by both decoders.

## Limitations

- These are message-section and delivery-state fixtures, not complete AMQP frames, transfers, links
  or connection traces. Management cases exercise message properties, application properties, bodies
  and correlations, not the `$management` link protocol or HTTP administration.
- Bytes reflect `AMQPNetLite` 2.5.5 encoding choices only. Other AMQP 1.0 encoders may produce
  equivalent values with different (non-canonical) constructor widths.
- `legacy.reencodeIdentical` records whether decoding and re-encoding a message with `AMQPNetLite`
  reproduces the exact original bytes. It is `false` for cases where the legacy object model normalizes
  bytes (for example, trailing null property-list fields or larger list/map width encodings). The
  checked-in `hex` and `sections` are the baseline wire bytes; consumers must preserve those section
  bytes explicitly rather than relying on legacy decode/re-encode fidelity.
- Absent bodies are normalized by `AMQPNetLite` to an empty `amqp-value` null section; those cases
  record the normalization in `encoderNote`.
- Error cases assert that both decoders reject the input, not a specific exception type or message.
- The 256 KiB cases model the broker message-size boundary; they are not an AMQP wire limit. Their
  large payload hex is intentionally omitted and identified by length, SHA-256 and deterministic body
  pattern.
- Unknown/described coverage is limited to values that `AMQPNetLite` can encode and decode. The
  corpus does not exhaustively fuzz malformed primitive encodings, invalid UTF-8, or all decimal
  encodings.
