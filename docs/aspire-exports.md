# Aspire CLI discovery and TypeScript AppHosts

`ServiceBusLite.Aspire.Hosting` (`0.3.0`) ships `net11.0` (C#) and `net10.0` (TypeScript restore) assemblies.

## Install with Aspire CLI

Install directly from NuGet.org with Aspire CLI 17.0.2:

**Bash**

```bash
aspire add ServiceBusLite.Aspire.Hosting --version 0.3.0 --non-interactive
```

**PowerShell**

```pwsh
aspire add ServiceBusLite.Aspire.Hosting --version 0.3.0 --non-interactive
```

### Use a local feed

To test a local repository build instead, pack `ServiceBusLite.Aspire.Hosting` and build `servicebus-lite:local` ([Docker](docker.md)), then:

- **C# AppHost:** Copy [samples/Aspire/NuGet.Config](../samples/Aspire/NuGet.Config) into your AppHost directory and update the feed path.
- **Aspire CLI:** Add a local `nuget.config` in the AppHost directory so the CLI does not touch user-level NuGet settings:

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

Merge the local feed into `aspire.config.json` (use forward slashes on Windows):

```json
{
  "integrationSources": {
    "default": { "enabled": false },
    "local": { "source": "/path/to/servicebus-lite/samples/Aspire/obj/feed" }
  }
}
```

Then discover, add, and restore:

**Bash**

```bash
aspire integration search ServiceBusLite --non-interactive
aspire add ServiceBusLite.Aspire.Hosting --version 0.3.0 --non-interactive
aspire restore --non-interactive
```

**PowerShell**

```pwsh
aspire integration search ServiceBusLite --non-interactive
aspire add ServiceBusLite.Aspire.Hosting --version 0.3.0 --non-interactive
aspire restore --non-interactive
```

Use a fresh `NUGET_PACKAGES` directory when repacking the same version to avoid cached copies.

## TypeScript AppHost

In `apphost.mts` (`typescript/nodejs`):

```ts
import { createBuilder } from './.aspire/modules/aspire.mjs';

const builder = await createBuilder();
const bus = await builder.addServiceBusLite('messaging');
await builder.addExecutable('probe', 'node', '.', ['probe.mjs'])
    .withReference(bus).waitFor(bus);
await builder.build().run();
```

Consumers receive `MESSAGING_CONNECTION_STRING`, `ConnectionStrings__messaging` (AMQP), and `MESSAGING_ADMIN_CONNECTION_STRING` (HTTP) with `UseDevelopmentEmulator=true`. Chain `.withLocalImage()` for local images or `.withManagementUi()` for the bundled Explorer image.

## Export limits

- `WithCorrelationRule`'s `ServiceBusLiteCorrelationFilter` overload is C# only; use `withSimpleCorrelationRule` in TypeScript for system-property correlation filters.
- `ServiceBusLite.Aspire.Hosting.Azure` and `ServiceBusLite.Aspire.Hosting.InProcess` are source-only (`<ProjectReference>`), not published NuGet packages.
- Arbitrary .NET callback/delegate overloads are not exported.
- C# and TypeScript AppHosts are verified; Go AppHosts are untested.
