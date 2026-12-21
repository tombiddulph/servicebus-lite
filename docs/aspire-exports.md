# ServiceBus Lite in Aspire AppHosts

Use **`ServiceBusLite.Aspire.Hosting` `0.1.0-preview.1`** in the AppHost. This
preview is packed locally. The tested combination is .NET SDK 11.0.101,
`Aspire.Hosting.AppHost` and Aspire CLI 17.0.2, Node 24.20.0 and TypeScript
5.9.3. The package contains a `net11.0` assembly for the C# AppHost and a
`net10.0` assembly because Aspire 17.0.2 restores TypeScript integrations
against .NET 10. Both depend on `Aspire.Hosting` 17.0.2.

## Install from a local feed

From the repository root:

```sh
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
docker build -t servicebus-lite:local .
```

For C#, the [sample AppHost](../samples/Aspire/AppHost/AppHost.csproj) is a
minimal `net11.0` executable with package references. Its
[NuGet.Config](../samples/Aspire/NuGet.Config) maps the exact package ID to
`obj/feed` relative to that file and uses NuGet.org for dependencies. Copy
both into a new directory and adjust the feed path, or use the CLI below.

For CLI discovery, start in a clean AppHost directory with **its own**
`nuget.config`. `aspire add` persists the source in NuGet configuration;
without a local file it can edit user settings. In a disposable AppHost,
start with this file:

```xml
<configuration>
  <packageSources>
    <clear />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <clear />
    <packageSource key="nuget.org"><package pattern="*" /></packageSource>
  </packageSourceMapping>
</configuration>
```

Merge this section into the AppHost's `aspire.config.json`, substituting the
absolute path of your trusted feed (use forward slashes on Windows):

```json
{
  "integrationSources": {
    "default": { "enabled": false },
    "local": { "source": "/path/to/servicebus-lite/samples/Aspire/obj/feed" }
  }
}
```

With Aspire CLI 17.0.2, run:

```sh
aspire integration search ServiceBusLite --non-interactive
aspire add ServiceBusLite.Aspire.Hosting --version 0.1.0-preview.1 --non-interactive
aspire restore --non-interactive
```

This limits integration discovery to the local feed. The CLI adds the package
source mapping and records the dependency in the C# project or TypeScript
`packages` section. Use a fresh `NUGET_PACKAGES` directory when repacking the
same version to avoid reusing a cached build.

## AppHost and workload

For C#, register `var bus = builder.AddServiceBusLite("messaging");` and call
`.WithReference(bus).WaitFor(bus)` on the consumer. The broker is run-only,
uses dynamic host ports and checks `/health`. Use synthetic data on a trusted
local machine: the emulator uses plaintext and does not verify credentials.

For a `typescript/nodejs` AppHost (`apphost.mts`), use the generated SDK:

```ts
import { createBuilder } from './.aspire/modules/aspire.mjs';

const builder = await createBuilder();
const bus = await builder.addServiceBusLite('messaging');
await builder.addExecutable('probe', 'node', '.', ['probe.mjs'])
    .withReference(bus).waitFor(bus);
await builder.build().run();
```

The [Node probe](../tests/aspire-exports/probe.mjs) reads these variables:

| Variable | Meaning |
| --- | --- |
| `MESSAGING_CONNECTION_STRING` | AMQP messaging endpoint |
| `ConnectionStrings__messaging` | Same value under the default .NET configuration key |
| `MESSAGING_ADMIN_CONNECTION_STRING` | Administration client connection string, using the HTTP listener's port |

Both connection strings use `Endpoint=sb://…` and
`UseDevelopmentEmulator=true`. Use the injected values directly; ports vary
per run. Avoid printing the values.

## Verification and limits

Run `bash tests/aspire-exports/smoke.sh` from the repository root with Docker,
the local image, the .NET 11 SDK, Node and npm. To reuse a differently tagged
`servicebus-lite` image set `SERVICEBUSLITE_TEST_IMAGE_TAG`. The script packs
into a temporary feed, runs the pinned CLI with isolated settings, generates
and type-checks the [TypeScript fixture](../tests/aspire-exports/apphost.mts),
then runs the Node probe under a clean C# AppHost using only packages.
It checks the two endpoints and the messaging alias without printing secrets.

The fixture also checks the generated tool, volume, management UI, diagnostics,
configuration, queue, topic, subscription, SQL rule and Explorer link methods.
This is a TypeScript compile check; the runtime check uses C#. `WithCorrelationRule`
accepts heterogeneous .NET properties and is excluded from generation.
No ServiceBus Lite callback overloads are exported. Arbitrary .NET delegates
and callback contexts cannot be passed through the generated API; see
[Aspire's export guidance](https://aspire.dev/extensibility/multi-language-integration-authoring/).
Go AppHosts are preview and untested here. No other AppHost languages have
been verified.
