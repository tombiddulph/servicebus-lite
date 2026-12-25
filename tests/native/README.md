# Local broker process tests

## Build and test a standalone archive

Use a native terminal and the **11.0.101** .NET SDK matching the machine.
The first build needs NuGet access. No Docker or running broker is required.

- Apple Silicon (`osx-arm64`): install Xcode Command Line Tools with
  `xcode-select --install`. Check `uname -m` reports `arm64` and use the
  Arm64 SDK outside Rosetta.
- Windows (`win-x64` or `win-arm64`): install Visual Studio 2022 or newer
  with **Desktop development with C++**, MSVC tools for the target CPU and
  the Windows SDK. Use a short checkout path, e.g. `C:\sbl`.
- Linux (`linux-x64` or `linux-arm64`): install clang and zlib development
  headers on a glibc system.

From the source root in Terminal or PowerShell:

```sh
dotnet run --file tests/native/archive.cs -c Release
```

This publishes for the current machine, packages the executable and native
SQLite library with notices, extracts the archive, verifies file hashes and
binary architectures (ELF, PE or Mach-O), and tests the extracted broker with
the .NET SDK. Run `dotnet run --file tests/native/archive.cs -c Release -- --self-test`
to test the offline ELF, PE and Mach-O binary checks directly. The normal broker
uses temporary SQLite storage; a separate listener fixture tests management
operations including disabled entities. Windows uses forced process cleanup;
Unix also checks graceful SIGTERM shutdown.

Look for `PASS <rid>:` and the archive path under `bin/native/`. Keep the
`.sha256` file alongside the `.zip` (Windows) or `.tar.gz` (Unix). To report
results, share the platform, sizes and PASS lines or the first error.
The Native AOT workflow uploads temporary review artifacts (`broker-<rid>`)
only on manual dispatch; `main` pushes and manual runs also print an advisory
Linux startup/RSS/payload summary. On `main` pushes it covers `win-x64`,
`win-arm64` and the verified hybrid `osx-arm64` archive; manual dispatch covers
only the Windows RIDs, and pull requests cover Linux only. Windows jobs first
run an explicit desktop toolchain check, while the macOS archive is built on
the trusted disposable Mac and verified before `native-osx-arm64` is uploaded;
there is no hosted macOS fallback. The
[Release workflow](../../docs/maintainers/release-runbook.md)
collects the verified `main` push archives and checks them before including
them in GitHub Releases.

CI sets `SBL_VERIFY_NATIVE_NOTICES=true` to check the exact restore graph
used for each native publish before removing temporary build files. This
requires `python3` (`python` on Windows) and uses the restored NuGet cache.

## Linux process probes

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
If another process takes the fixture's reserved HTTP port before it binds,
the self-test selects fresh ports up to twice. Other failures and real broker
launches are never retried. Unexpected exits report the phase and exit code.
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
