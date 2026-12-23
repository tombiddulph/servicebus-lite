# Aspire CLI discovery and TypeScript AppHosts

Install `ServiceBusLite.Aspire.Hosting` (`0.1.0`) from a trusted local
feed or, after publication, NuGet.org for C# or TypeScript Aspire AppHosts. The package ships
both `net11.0` (C#) and `net10.0` (TypeScript restore) assemblies; see
[compatibility](compatibility.md) for tested SDK, Aspire CLI and
Node/TypeScript versions.

## Install from NuGet.org or a local feed

After package and image publication, use Aspire CLI 17.0.2 to run
`aspire add ServiceBusLite.Aspire.Hosting --version 0.1.0 --non-interactive`;
`AddServiceBusLite` defaults to `ghcr.io/tombiddulph/servicebus-lite:0.1.0` with
`ImagePullPolicy.Missing` (use `.WithLocalImage()` or `.WithLocalImage(tag)`
instead of `.WithImageTag(tag)` for locally built images).

To test an unpublished local build instead, pack the hosting package and build
`servicebus-lite:local` first (see [Docker](docker.md) and the
[Aspire sample](../samples/Aspire/README.md)):

- **C# AppHost**: Copy [samples/Aspire/NuGet.Config](../samples/Aspire/NuGet.Config)
  (which maps `ServiceBusLite.Aspire.Hosting` to the local feed) into your
  AppHost directory and adjust the feed path.
- **Aspire CLI (`aspire add`)**: Start in an AppHost directory with its own
  `nuget.config` so the CLI does not modify user-level NuGet settings:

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

Merge the local feed into `aspire.config.json` (use forward slashes in paths on
Windows):

```json
{
  "integrationSources": {
    "default": { "enabled": false },
    "local": { "source": "/path/to/servicebus-lite/samples/Aspire/obj/feed" }
  }
}
```

Then discover and add the package with Aspire CLI 17.0.2:

```sh
aspire integration search ServiceBusLite --non-interactive
aspire add ServiceBusLite.Aspire.Hosting --version 0.1.0 --non-interactive
aspire restore --non-interactive
```

Use a fresh `NUGET_PACKAGES` directory when repacking the same version to avoid
reusing a cached build.

## TypeScript AppHost usage

In a `typescript/nodejs` AppHost (`apphost.mts`), call the generated SDK:

```ts
import { createBuilder } from './.aspire/modules/aspire.mjs';

const builder = await createBuilder();
const bus = await builder.addServiceBusLite('messaging');
await builder.addExecutable('probe', 'node', '.', ['probe.mjs'])
    .withReference(bus).waitFor(bus);
await builder.build().run();
```

Consumers receive `MESSAGING_CONNECTION_STRING` and
`ConnectionStrings__messaging` (AMQP) plus `MESSAGING_ADMIN_CONNECTION_STRING`
(HTTP), all with `UseDevelopmentEmulator=true`. Use injected values directly,
as host ports vary per run. The container broker is headless:
`WithManagementUi()` only sets `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`
for a separately managed Explorer and adds no UI link; `WithExplorerLink()` is a
no-op, and the private channel cannot cross the container boundary. See
[Aspire hosting](aspire.md) for details. For local safety limits, see
[SECURITY.md](../SECURITY.md).

## Export limits

- The `ServiceBusLiteCorrelationFilter` overload of `WithCorrelationRule` is C#
  only (excluded from multi-language generation due to heterogeneous .NET
  property types); use `withSimpleCorrelationRule` in TypeScript for standard
  system-property correlation filters.
- `ServiceBusLite.Aspire.Hosting.Azure` and `ServiceBusLite.Aspire.Hosting.InProcess`
  are source-only repository projects (`IsPackable=false`) referenced via
  `<ProjectReference>`, not published NuGet packages.
- No ServiceBus Lite callback overloads or arbitrary .NET delegates are
  exported; see
  [Aspire's export guidance](https://aspire.dev/extensibility/multi-language-integration-authoring/).
- Only C# and TypeScript AppHosts are verified; Go AppHosts are untested.
