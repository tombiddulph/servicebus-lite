# Native downloads

The [0.2.0 release](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0) ships standalone Native AOT broker binaries for Windows, Linux, and Apple Silicon macOS — no Docker, .NET runtime, or source checkout required.

## Downloads

| Platform | Architecture | Archive |
| --- | --- | --- |
| Windows | x64 | [servicebus-lite-0.2.0-win-x64.zip](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-win-x64.zip) |
| Windows | Arm64 | [servicebus-lite-0.2.0-win-arm64.zip](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-win-arm64.zip) |
| Linux | x64 (`x86_64`) | [servicebus-lite-0.2.0-linux-x64.tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-linux-x64.tar.gz) |
| Linux | Arm64 (`aarch64`) | [servicebus-lite-0.2.0-linux-arm64.tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-linux-arm64.tar.gz) |
| macOS | Apple Silicon (`arm64`) | [servicebus-lite-0.2.0-osx-arm64.tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-osx-arm64.tar.gz) |

There is no standalone archive for Intel macOS — use the [.NET tool](dotnet-tool.md) or [Docker](docker.md) instead.

Download your archive and [SHA256SUMS](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/SHA256SUMS) into the same folder. Extract into a fresh directory and keep the bundled SQLite library beside the executable (`e_sqlite3.dll`, `libe_sqlite3.so`, or `libe_sqlite3.dylib`), even in memory mode.

## Verify, extract, and run

Change `x64` to `arm64` (or `osx-arm64.tar.gz` on Apple Silicon) if needed:

**Bash**

```bash
archive=servicebus-lite-0.2.0-linux-x64.tar.gz   # or -osx-arm64.tar.gz on Apple Silicon
if command -v sha256sum >/dev/null; then
  awk -v name="$archive" '$2 == name' SHA256SUMS | sha256sum --check -
else
  awk -v name="$archive" '$2 == name' SHA256SUMS | shasum -a 256 --check -
fi
mkdir broker
tar -xzf "$archive" -C broker
cd broker
./ServiceBusLite.Native
```

**PowerShell**

```pwsh
$archive = 'servicebus-lite-0.2.0-win-x64.zip'
$digest = (Get-FileHash -Algorithm SHA256 $archive).Hash
if ((Get-Content .\SHA256SUMS) -notcontains "$digest  $archive") {
    throw 'Checksum missing or incorrect. Re-download the archive and SHA256SUMS.'
}
Expand-Archive -LiteralPath $archive -DestinationPath .\broker -ErrorAction Stop
Set-Location .\broker
.\ServiceBusLite.Native.exe
```

On macOS, if Gatekeeper blocks the first launch, verify the checksum above and allow the binary in **System Settings → Privacy & Security**.

## Check readiness and connect

**Bash**

```bash
curl -fsS http://127.0.0.1:5300/health
```

**PowerShell**

```pwsh
Invoke-RestMethod http://127.0.0.1:5300/health
```

Connect to the default `orders` queue with:

```text
Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Press `Ctrl+C` to stop. To persist data across restarts, set `SERVICEBUSLITE_METADATA_PATH` to a SQLite file in an existing writable directory (see [Configuration](configuration.md)).

## Optional: open Explorer

Restart the broker with the [local management channel](configuration.md#local-management-channel) enabled:

**Bash**

```bash
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true ./ServiceBusLite.Native
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
.\ServiceBusLite.Native.exe
```

Download and verify the [portable Explorer ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip) (requires the ASP.NET Core 11 runtime), extract it separately, and run `dotnet ServiceBusLite.Explorer.Host.dll` in another terminal as the same OS user. Open `http://127.0.0.1:5301/$explorer/`. See the [Explorer guide](management-ui.md).
