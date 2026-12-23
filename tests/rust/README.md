# Azure Service Bus Rust SDK probe

Run `bash tests/rust/run.sh` from the repository root on Linux. Use the .NET
SDK in `global.json`, Rust and Cargo 1.100.1, a C toolchain, `pkg-config`,
OpenSSL with development headers, Bash and GNU `timeout`. The first build
downloads dependencies from GitHub and crates.io.

Set `SERVICEBUSLITE_BROKER` to the absolute path of an installed
`servicebus-lite` tool executable to use that broker without building
`src/ServiceBusLite`. The automatic **Test** workflow does this for pull
requests affecting Rust or the broker and for pushes to `main`. Without it,
the script builds and runs the broker from the repository, which is the
local and manual **Integration** workflow (`rust` lane) fallback.

The [upstream AMQP client](https://github.com/Azure/azure-sdk-for-rust/tree/da945e06fc9716314091db83eb0c7d1695339b32/sdk/servicebus/azure_messaging_servicebus)
is an unpublished 0.22.0 development version. `Cargo.toml` pins the commit
and `Cargo.lock` pins its dependencies, including `azure_core_amqp` 1.1.0.
The crates.io 0.21.0 release has a different API.

The SDK builds `amqps://<namespace>:5671` and accepts a token credential.
It has no emulator connection-string setting. The probe fixes the namespace
to `127.0.0.1`, supplies a synthetic token without contacting Azure, and
trusts a temporary self-signed server certificate only in the client process.
The broker runs with an isolated environment containing only `PATH`, `HOME`,
`DOTNET_ROOT` (so an installed tool apphost can find the runtime) and explicit
broker settings. It uses an empty in-memory store with the default `orders`
queue, unchecked credentials, Explorer disabled and HTTP administration on
15302. Both ports must be free. The script checks its own broker’s readiness,
limits the client run to 60 seconds, stops the broker and removes the
certificate.

## Observations

- Send and peek-lock receive preserve the body, message ID and application
  property. Abandon redelivers the same message, which the probe completes.
- Opening the dead-letter receiver while the first receiver is connected
  fails with `LinkStolen: Link '' has been attached already.` A second live
  client also fails. This revision uses the same `servicebus-client` container
  ID and empty receiver link name. Closing the first connection before opening
  the second allows the probe to read and complete the dead letter.
- `dead_letter_message` accepts a reason but calls `reject_delivery` without
  passing it. The probe verifies the broker’s fallback `DeadLettered` reason
  and original body. Recheck this expectation when upgrading the SDK.
- Administration, management peek, sessions and topics are outside this probe.
