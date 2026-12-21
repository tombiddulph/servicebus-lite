# Run as a .NET tool

Build and install the tool from a local folder with the .NET 11 SDK. From the repository root:

```sh
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o ./src/ServiceBusLite/bin/tool-packages
dotnet tool install ServiceBusLite --version 0.1.0-preview.1 --source ./src/ServiceBusLite/bin/tool-packages --tool-path ./src/ServiceBusLite/bin/local-tools
```

Run `./src/ServiceBusLite/bin/local-tools/servicebus-lite` (`.\src\ServiceBusLite\bin\local-tools\servicebus-lite.exe` in PowerShell). The installed tool also works outside the checkout; it requires the .NET 11 and ASP.NET Core 11 runtimes, both included in the .NET 11 SDK.

The broker starts on `127.0.0.1:5672` with the `orders` queue. HTTP administration and `/health` are on `127.0.0.1:5300`. Connect with your existing SDK:

```text
Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Storage is in memory by default. Set `SERVICEBUSLITE_METADATA_PATH` to a SQLite file in an existing writable directory before starting the tool to retain SDK-created entities and messages across restarts.

To share the tool privately, copy the `.nupkg` from `tool-packages` and point `--source` at the directory containing it. For the container alternative, see [Docker](docker.md).
