# Local broker process tests

Run these .NET 11 file-based apps from the repository root on Linux.
The driver launches the broker on two fresh loopback ports, uses disposable
storage and checks HTTP readiness, SIGTERM exit and invalid configuration.
It discards broker output to avoid capturing credentials. The child gets
an isolated environment; the optional client command inherits the test
runner environment and receives the AMQP port via a literal `{port}` argument.

```sh
dotnet run --file tests/native/driver.cs -c Release -- --self-test
dotnet run --file tests/native/driver.cs -c Release -- --foundation /absolute/path/to/ServiceBusLite.Native
```

The self-test starts the driver itself as a fixture, exercising normal
shutdown, crash, readiness timeout, ignored SIGTERM and client failure.
`--foundation` expects initialization only. `--listener` expects a broker
started with `--listener-smoke` and a preconfigured `native-smoke` queue.

For the managed baseline, create the queue through Atom and run the official
.NET SDK in a separate process:

```sh
dotnet build src/ServiceBusLite.Native -c Release
dotnet run --file tests/native/driver.cs -c Release -- \
  --managed-baseline src/ServiceBusLite.Native/bin/Release/net11.0/ServiceBusLite.Native \
  -- dotnet run --file tests/native/interop.cs -c Release -- '{port}'
```

The SDK checks single and batch sends, typed properties, body bytes,
settlement and empty receive. It requires working delivery and CBS. Use
independent wire tests for protocol details shared by the SDK and broker.

Verify the published broker and separate Explorer together, including SQLite
recovery, transactional routing, forwarding, session state and IPC reads:

```sh
dotnet publish src/ServiceBusLite.Explorer.Host -c Release -o /tmp/sbl-explorer
dotnet run --file tests/native/restart.cs -c Release -- \
  /path/to/ServiceBusLite.Native /tmp/sbl-explorer/ServiceBusLite.Explorer.Host
```

Append the path to the `ServiceBusLite` executable built from `fee79f6`
to seed the disposable database with the previous broker. The test stops
that process before starting the new executable against the same database.

## Linux publish size

```sh
dotnet run --file tests/native/payload.cs -c Release -- --self-test
dotnet run --file tests/native/payload.cs -c Release -- /path/to/publish
```

The JSON inventory reports runtime and debug bytes separately, with SHA-256
hashes for each file. It checks the foundation publish layout. Run the
architecture guard and launch checks separately.
