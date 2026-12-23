# ADR: Explorer hosting and controls

**Historical decision:** [Native AOT broker and separate Explorer](adr-native-aot.md)
supersedes the shared listener and packaging described below. The choice of
Interactive Server and native controls still applies.

## Decision

Host Service Bus Explorer using **.NET 11 Interactive Server** on the existing Kestrel administration listener, packaged as a Razor Class Library (`ServiceBusLite.Explorer`) with **native HTML and Blazor controls**.

## Context

Explorer must work completely offline inside the standalone executable, .NET tool, and OCI image without a separate frontend build pipeline or external CDN requests, while sharing the administration port without interfering with `/health` or HTTP/Atom entity routes.

Two UI control approaches were evaluated:

| Criterion | Native HTML + Blazor (chosen) | Fluent UI Blazor 5.1.0 (rejected) |
|---|---|---|
| Keyboard and focus | Predictable Tab/Enter flow with explicit `aria-pressed`, visible focus, and keyed rows. | `FluentDataGrid` selection required Enter (Space left selection empty); keyboard column resizing unverified. |
| Paging | Fits sparse, cursor-based sequence paging directly. | `FluentPaginator` assumes indexed pages and needs adaptation for sparse sequences. |
| Offline footprint | Zero extra packages or frontend build overhead. | Added 46 files (~3 MB) to Release publish output. |

## Architecture and routing

Explorer follows the [browser safety policy](../browser-safety.md) (enabled on standalone loopback, opt-in on wildcard/container binds, disabled via `SERVICEBUSLITE_UI_ENABLED=false`, with host/origin validation before dispatch).

The host keeps `CreateSlimBuilder`, cleared configuration sources, an explicit Kestrel listener, a 256 KiB request limit, and `WebApplicationOptions.ContentRootPath = AppContext.BaseDirectory`. Mounting under `/$explorer` moves the prefix into `PathBase`:

```csharp
app.Map("/$explorer", branch =>
{
    branch.UseRouting();
    branch.UseAntiforgery();
    branch.UseEndpoints(routes =>
    {
        routes.MapStaticAssets();
        routes.MapRazorComponents<Workspace.App>().AddInteractiveServerRenderMode();
    });
});
app.UseRouting(); // Routes /health and the GET/PUT/DELETE Atom catch-all.
```

Using `<BasePath />`, `<ImportMap />`, `@Assets["_framework/blazor.web.js"]`, and relative links keeps all static assets, negotiation, and SignalR sockets under `/$explorer/`, reserving `/$explorer/api/v1` for the management JSON API without a root fallback.

## Consequences

- **Small offline footprint:** No third-party UI component suite or JS build step for core controls.
- **Full control over paging and focus:** Explicit table actions match sparse sequence cursors; skip links mitigate long Tab chains across 100-row pages.
- **Binary payloads stay bounded:** `InputFile` uses bounded `OpenReadStream` reads within default SignalR hub limits, rendering only the selected message body.

## Contributor build gotchas

1. **RCL static framework assets:** When all `.razor` files live in `ServiceBusLite.Explorer` (`Microsoft.NET.Sdk.Razor`) and the host uses `Microsoft.NET.Sdk.Web`, set `<RequiresAspNetWebAssets>true</RequiresAspNetWebAssets>` in the host project or published builds return `404` for `_framework/blazor.web.js`.
2. **Slim-builder static web assets:** Call `builder.WebHost.UseStaticWebAssets()` so non-published build output resolves static assets. In Debug builds, `-p:EnableHotReloadInRuntimeConfigDevFile=false` avoids a root probe to `/_framework/dotnet-browser-tools/hot-reload-settings.json` (Release publish needs no flag).
3. **Tool packing with Web SDK:** `Microsoft.NET.Sdk.Web` disables packing by default; keep `<IsPackable>true</IsPackable>` alongside `PackAsTool` so `dotnet pack` includes the RCL, endpoint manifest, CSS, and framework scripts.
