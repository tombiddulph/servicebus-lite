# Native AMQP codec (#54)

Owned-buffer AMQP 1.0 message codec for `Microsoft.Azure.Amqp` 2.7.5. The
implementation uses only documented AMQP primitives and explicit readers/writers:
there is no reflection-based contract serialization and no AMQPNetLite reference.

## Public entry points

`ServiceBusLite.Native.Codec.AmqpMessageCodec` is the entry point:

- `Decode(ReadOnlyMemory<byte> payload, uint messageFormat)` decodes a single
  message (`format = 0`) or a Service Bus batch (`0x80013700`) into
  `ServiceBusLite.Broker.Message` values backed by owned canonical bytes.
- `DecodeSend(ReadOnlyMemory<byte> payload, uint messageFormat)` is the ingress
  wrapper: it preserves exact canonical bytes and typed ids for messages that
  already have a message-id, and assigns a stable GUID `"N"` string id by
  rewriting only the properties section (including every batch item) when the
  id is missing. The rewritten message must still fit the 256 KiB limit.
- `DecodeSingle(...)` and `DecodeBatch(...)` are focused wrappers.
- `DecodeEnvelope(...)` returns an `AmqpEnvelope` typed view of one message
  (header, properties with typed IDs, annotations, application properties, body
  sections/values, footer and exact section spans).
- `CreateDelivery(ReceivedMessage received, bool peek = false)` returns an owned
  `AmqpMessage` delivery with broker header/annotations/expiry, DLQ properties
  and delivery tag.
- `RewriteApplicationProperties(...)` replaces only the application-properties
  section, preserving every other section byte-for-byte. `Rewrite(Message, ...)`
  returns a broker message copy with isolated user properties.
- `Encode(AmqpMessage)`, `Encode(AmqpMessageContent)` and
  `EncodeManagementReply(...)` produce owned canonical message bytes. Replies
  preserve the request's typed message-id as the correlation-id.
- `StringIdentifier(...)` is the old-host compatible string projection used for
  broker routing/diagnostics; typed views keep the original AMQP identifier type.

## Buffer ownership and cloning boundary

Public `Decode` and `DecodeSend` copy each canonical message into an owned
array. The batch wrapper is only read during decoding. The source transfer
buffer may be reused or disposed immediately after the call.
`Broker.Message.PayloadMemory` holds those canonical bytes; `Decode`
never reserializes or rewrites untouched sections. The public
`Broker.Message.Payload` accessor is a defensive mutable copy boundary, and
`MessageQueue` cloning continues to isolate queued entries from caller arrays.

Internal ingress transfers its freshly read array to the codec. Callers must
never mutate or pool that array after transfer. Metadata parsing validates
binary data section lengths and records section spans without materializing
the data. Full envelope decoding still returns independently mutable data.

`CreateDelivery` never mutates stored payload bytes: it copies the original
body and footer directly into the final delivery array and returns an
`AmqpMessage` whose lifetime is independent of the broker message.
Disposing that delivery does not invalidate the stored
message or the input `ReceivedMessage`. The caller owns the returned
`AmqpMessage` and must dispose it after sending. Modified/action messages also
get new owned byte arrays; original and sibling messages keep their own bytes.

## Typed value model and validation

Typed values use standard CLR primitives plus:

- `AmqpSymbol` for symbols (library type)
- `AmqpDecimal` retaining raw decimal32/64/128 octets and width
- `AmqpArray` retaining the element constructor/descriptor and raw items
- `AmqpMap` and `List<object?>` for maps/lists
- `DescribedType` for described values, including unknown descriptors, preserving
  whether the descriptor was a string, symbol or ulong
- owned `byte[]` for binary values

Validation rejects empty/truncated/oversized input, unknown formats, unknown or
out-of-order/duplicate sections, malformed collection sizes/counts, odd map
counts, invalid UTF-8/symbols, invalid field types, non-string application
property keys, nesting deeper than 64 and runaway zero-width array expansion.
Limits are 256 KiB per message and 64 Ki batch messages. Failures surface as
`InvalidDataException` with no payload content in the message. The whole batch is
validated before any broker message is returned.

## Tests and corpus handoff

Focused tests live in `tests/ServiceBusLite.Native.Tests/` (an independent xUnit
project with `InternalsVisibleTo` supplied from `AssemblyInfo.cs`). They cover
hand-written wire bytes, typed properties/IDs/decimals/binary values, body kinds,
batches, malformed/oversized input, action rewrites, typed replies, delivery
annotations/DLQ fields, payload isolation and Microsoft.Azure.Amqp interop.
