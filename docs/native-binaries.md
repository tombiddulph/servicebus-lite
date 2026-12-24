# Run the native broker

The [0.1.0 release](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.1.0)
includes a standalone Native AOT broker for Windows and Linux. It runs without
Docker, a .NET installation or a source checkout. Use it on a trusted local
machine with synthetic data: the default loopback listeners accept development
credentials without validation.

## Choose a download

| Platform | Architecture | Broker archive |
| --- | --- | --- |
| Windows | x64 | [servicebus-lite-0.1.0-win-x64.zip](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.1.0/servicebus-lite-0.1.0-win-x64.zip) |
| Windows | Arm64 | [servicebus-lite-0.1.0-win-arm64.zip](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.1.0/servicebus-lite-0.1.0-win-arm64.zip) |
| Linux | x64 (`x86_64`) | [servicebus-lite-0.1.0-linux-x64.tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.1.0/servicebus-lite-0.1.0-linux-x64.tar.gz) |
| Linux | Arm64 (`aarch64`) | [servicebus-lite-0.1.0-linux-arm64.tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.1.0/servicebus-lite-0.1.0-linux-arm64.tar.gz) |

Check **Settings → System → About → System type** on Windows or run `uname -m`
on Linux. On macOS, use the [.NET tool](dotnet-tool.md) or [Docker](docker.md).
For a local [Explorer](management-ui.md) connection on macOS, choose the tool.

Download the archive and [SHA256SUMS](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.1.0/SHA256SUMS)
to the same directory. Open a terminal there. The examples use x64; change
`x64` to `arm64` in the filename for Arm64. Use a fresh extraction directory
and keep the bundled SQLite library beside the executable, even in memory mode.

## Windows (PowerShell)

```powershell
$archive = 'servicebus-lite-0.1.0-win-x64.zip'
$digest = (Get-FileHash -Algorithm SHA256 $archive).Hash
if ((Get-Content .\SHA256SUMS) -notcontains "$digest  $archive") {
    throw 'Checksum missing or incorrect. Download the archive and SHA256SUMS again.'
}
Expand-Archive -LiteralPath $archive -DestinationPath .\broker -ErrorAction Stop
Set-Location .\broker
.\ServiceBusLite.Native.exe
```

## Linux (Bash)

```bash
archive=servicebus-lite-0.1.0-linux-x64.tar.gz
awk -v name="$archive" '$2 == name' SHA256SUMS | sha256sum --check - &&
  mkdir broker &&
  tar -xzf "$archive" -C broker &&
  cd broker &&
  ./ServiceBusLite.Native
```

## Check readiness and connect

In another terminal, run `curl -fsS http://127.0.0.1:5300/health` on Linux
or `Invoke-RestMethod http://127.0.0.1:5300/health` in PowerShell. Look for
`ready` set to `true`. If a port is in use, stop the other broker or set
`SERVICEBUSLITE_AMQP_PORT` and `SERVICEBUSLITE_ADMIN_PORT` before starting.

With the defaults, send a message to the `orders` queue using the
[SDK example](index.md#quick-start) and this AMQP connection string:

```text
Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Press `Ctrl+C` to stop. In-memory data is discarded. To keep data across
restarts, set `SERVICEBUSLITE_METADATA_PATH` to a database file in an existing
writable directory before launch. Use one broker per file. See
[storage and migration](migration.md) for backup and upgrade guidance.

## Optional: open Explorer

Stop the broker and restart it from the extracted directory with local
management enabled:

```powershell
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
.\ServiceBusLite.Native.exe
```

```bash
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true ./ServiceBusLite.Native
```

Download the [portable Explorer ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.1.0/servicebus-lite-0.1.0-explorer.zip),
check its SHA-256 against the same manifest and extract it separately.
Explorer requires the **ASP.NET Core 11 runtime**. In another terminal as the
same OS user, run `dotnet ServiceBusLite.Explorer.Host.dll` from the Explorer
directory. Open `http://127.0.0.1:5301/$explorer/`. Port `5300` remains the
broker's health and administration endpoint. See the [Explorer guide](management-ui.md)
for multiple instances and troubleshooting.
