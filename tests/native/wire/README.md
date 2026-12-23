# Independent raw AMQP 1.0 probes for #53

`probe.cs` is a single-file .NET 11 file-based app (`PublishAot=false`) that
speaks AMQP 1.0 directly over `TcpClient` with raw bytes. It does not reference
AMQPNetLite, `Microsoft.Azure.Amqp`, the SDK, or any AMQP package, and it has
no credentials or external target support. Every connection is to
`127.0.0.1` on the `--port` provided.

## Command

Against an already running local broker on a fresh loopback port (managed or
native):

```sh
dotnet run --file tests/native/wire/probe.cs -c Release -- --port <port> [--verbose]
```

Example managed-broker setup for a disposable run (run from the repository root;
the probe itself only takes `--port`):

```sh
dotnet build src/ServiceBusLite/ServiceBusLite.csproj -c Release
cat > /tmp/opencode/wire-config.json <<'EOF'
{
  "UserConfig": {
    "Namespaces": [{
      "Name": "native-wire",
      "Queues": [
        { "Name": "native-smoke" },
        { "Name": "disabled", "Properties": { "Status": "Disabled" } }
      ]
    }]
  }
}
EOF
SERVICEBUSLITE_AMQP_PORT=<port> \
SERVICEBUSLITE_ADMIN_PORT=<other-port> \
SERVICEBUSLITE_METADATA_PATH=/tmp/opencode/wire-broker.db \
SERVICEBUSLITE_CONFIG_PATH=/tmp/opencode/wire-config.json \
SERVICEBUSLITE_UI_ENABLED=false \
  ./src/ServiceBusLite/bin/Release/net11.0/ServiceBusLite &
dotnet run --file tests/native/wire/probe.cs -c Release -- --port <port>
```

## Fixture assumptions

The broker must be configured with:

- plain AMQP on the loopback `--port`;
- **SASL ANONYMOUS required first** (the probe negotiates SASL ANONYMOUS, and
  separately verifies that sending a direct AMQP header without SASL is
  rejected);
- an active queue `native-smoke` with **no backlog** (the probe consumes every
  message it sends; a fresh disposable database is expected);
- no queue named `missing`;
- a queue named `disabled` with `Status: Disabled`.

Assertions are intentionally strict against the managed baseline and the #53
listener contract:

- server `Open` advertises a valid `max-frame-size`; `Begin` answers
  `remote-channel=0` and enough handles;
- accepted sender/receiver attaches oppose the client role, echo the address,
  assign unique peer handles independent of the client's handles, and
  advertise a 262144-byte `max-message-size`;
- the broker grants sender-link credit via `Flow`; transfers wait for that
  credit;
- missing-entity attaches are rejected with a link `Detach` (`closed=true`,
  condition `amqp:not-found`, non-empty description); disabled receivers use
  `com.microsoft:entity-disabled`; a sender attach to `disabled` is accepted
  and its transfer is rejected with a `Rejected` outcome carrying
  `com.microsoft:entity-disabled`; an empty attach address is
  `amqp:invalid-field`;
- clean client detach responds with `Detach closed=true` and no error;
- drain requests (including repeated zero-credit drain on an idle link) receive
  a `Flow` with `link-credit=0` and the expected `delivery-count`; the broker
  baseline leaves the optional drain flag false, so that flag is not asserted;
- a fragmented delivery (three transfer frames, one frame split across TCP
  writes) preserves the exact Data section bytes and settles with `Accepted`;
- multiple links on one session stay isolated;
- graceful close with an active (credited) and an idle receiver responds
  `End`/`Close` without error and closes TCP; broker-triggered shutdown may use
  `amqp:connection:forced` on `Close`;
- abrupt socket disposal does not poison the listener, and a frame length above
  the advertised 256 KiB limit closes that connection without disrupting fresh
  connections.

Each frame/operation has a bounded 10-second timeout; the normal probe has a
75-second overall deadline. `--hold-for-shutdown` has a 45-second deadline.

## Broker shutdown with active and idle receivers

`--hold-for-shutdown` attaches a sender, an active receiver (credited and
waiting after one completed delivery), and an idle receiver, writes a ready
file, and waits for the broker to close the connection:

```sh
dotnet run --file tests/native/wire/probe.cs -c Release -- \
  --port <port> --hold-for-shutdown --ready-file /tmp/opencode/wire-ready
# Once the file appears, send SIGTERM to the local broker process.
```

The probe fails if the broker does not close the connection within the bounded
timeout. It prints `FAIL <phase>: ...` and exits 1 on any failed assertion or
timeout, 2 on argument misuse, and 0 when every check passes.

## Out of scope / gaps

The probe does not launch or kill the broker by itself (the external process
driver owns lifecycle; the ready file coordinates the shutdown case), does not
exercise deleted/recreated entities, connection limits, listener port reuse,
TLS/AMQPS, MSSBCBS/credentials/CBS, management links, or the management API.
Those belong to the listener/security/management qualification tracks.
