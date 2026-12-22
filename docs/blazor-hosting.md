# Explorer hosting and controls

**Private design decision `#91`:** use .NET 11 Interactive Server on the existing administration listener, with a Razor Class Library (RCL) and native HTML controls. A 100-row page worked offline with the default SignalR limits. A table with explicit actions fits sequence-based paging and keeps focus and selection under our control. This was a disposable proof; private issue `#105` covered production integration.

## Hosting

Follow the [browser launch and trust policy](browser-safety.md): enable Explorer by default on standalone loopback, require explicit opt-in on wildcard/container binds, and leave admin-only hosts off. `SERVICEBUSLITE_UI_ENABLED=false` removes the entire branch. Print the local link when enabled; leave opening a browser to the developer. Validate authority and origin, including upgrades and reconnects, before dispatch.

Keep `CreateSlimBuilder`, cleared configuration sources, explicit Kestrel listener and 256 KiB request limit. Set `WebApplicationOptions.ContentRootPath = AppContext.BaseDirectory`. Register `AddRazorComponents().AddInteractiveServerComponents()`. The tested routing order was:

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
app.UseRouting(); // Route /health and the existing GET/PUT/DELETE Atom catch-all here.
```

`Map` moves the prefix into `PathBase`. In the RCL use `<BasePath />`, `<ImportMap />`, `@Assets["_framework/blazor.web.js"]`, relative links and an interactive `Routes` component. This keeps assets, negotiation and sockets under `/$explorer/` even on mapped ports. Reserve `/$explorer/api/v1` for management. Avoid a root UI fallback.

Three build details mattered:

- Use `Microsoft.NET.Sdk.Web` for the host and `Microsoft.NET.Sdk.Razor` for the RCL. With all `.razor` files in the RCL, the first publish served HTML and CSS but returned **404 for Blazor JS**. Set `<RequiresAspNetWebAssets>true</RequiresAspNetWebAssets>` in the host.
- Call `builder.WebHost.UseStaticWebAssets()` for build output; otherwise the slim host returned 404 for both assets. Debug also probed root `/_framework/dotnet-browser-tools/hot-reload-settings.json`; `-p:EnableHotReloadInRuntimeConfigDevFile=false` removed that probe. Release publish needed no such flag.
- Web SDK disabled packing by default. With `<IsPackable>true</IsPackable>` alongside `PackAsTool`, `dotnet pack` included the RCL, endpoint manifest, CSS and framework script.

## Control choice

| Check | Native HTML + Blazor (ASP.NET Core 11.0.1, MIT) | [Fluent UI Blazor 5.1.0](https://www.nuget.org/packages/Microsoft.FluentUI.AspNetCore.Components/5.1.0) (MIT, net11.0) |
|---|---|---|
| Keyboard and focus | Tab to a row button; Enter loaded details and retained focus. Use `aria-pressed`, visible focus and keyed rows. | `FluentDataGrid` with single `SelectColumn`: Down moved focus to row 2; Enter selected it. Space alone left selection empty in this fixture. |
| Paging and resize | Space on Next showed 101–200. A labelled range input changed column width with Right. Use server continuation and a history of previous cursors. | `FluentPaginator` advanced with Enter and kept focus; dragging changed column width. Its indexed pages need adaptation for sparse sequences. Keyboard resizing remains unverified. |
| Binary | `InputFile` with bounded `OpenReadStream` worked. Render the selected body only. | `FluentInputFile` offers size limits and progress. The same stream and broker limits apply; file control untested. |
| Offline cost | No extra component package or frontend build. | Grid, styles and JS loaded locally. Adding only `Microsoft.FluentUI.AspNetCore.Components` increased Release publish by 46 files / 2,971,147 bytes (including compressed variants). |

Keep native controls as the fallback if richer grids are revisited. A table with 100 buttons has a long Tab sequence: provide a skip link to the inspector and paging controls. Verify with assistive technology before release.

```text
Desktop: [search / entity tree] | [Peek, state, Previous/Next] | [Body / Properties]
         collapsible navigation | [scrollable summary table]   | adjustable inspector
Narrow:  [Entities] [breadcrumb] → toolbar → table → selected detail
         drawer returns focus     wrap       local scroll   Back restores row focus
```

## Reproduce the proof

1. In a scratch project (original private baseline `9db546f`), apply the host recipe above. Use test ports 15391 (HTTP) and 15691 (AMQP). In the RCL map `/` and `/queues/{Name}`, include `wwwroot/site.css`, and render two synthetic pages of 100 numbered rows. On selection generate 255 × 1024 bytes (`i % 256`) and display base64 in a wrapping `<pre>`. Use the same fixture for upload.
2. With SDK 11.0.101 run `dotnet publish src/ServiceBusLite -c Release -p:UseAppHost=false -o out`, then `dotnet out/ServiceBusLite.dll` from outside `out`. Repeat against Linux ASP.NET 11.0.1 with the published directory mounted read-only:

   ```sh
   docker run --rm --user 1654:1654 -w /tmp -v "$PWD/out:/app:ro" \
     -e SERVICEBUSLITE_CONTAINER_BIND=true -e SERVICEBUSLITE_UI_ENABLED=true \
     -p 127.0.0.1:15392:15391 mcr.microsoft.com/dotnet/aspnet:11.0 dotnet /app/ServiceBusLite.dll
   ```

3. **Passed on Windows and Docker (UID 1654)** with Playwright/Chromium 151, blocking off-origin page requests. `/health` reported ready. Atom PUT/GET `/explorer`, GET `/$Resources/queues` and DELETE `/explorer` succeeded; subsequent GET returned 404. Navigate from `/$explorer/`, reload `/$explorer/queues/explorer`, check fingerprinted CSS/JS and 100 rows with empty detail. Unknown UI page and unprefixed assets returned 404; root `POST /_blazor/negotiate` returned 405.
4. Enter on row 1 produced 348,160 base64 characters; decoded bytes matched. At 360 px the body wrapped without page overflow. Upload SHA-256 matched using `OpenReadStream(256 * 1024)` with the default 32 KiB inbound hub limit.
5. On page two, close the captured WebSocket with code 4001. Immediately use `ServiceBusAdministrationClient` (Azure.Messaging.ServiceBus 7.21.0) on the HTTP port to read `explorer`, set `MaxDeliveryCount` to 8 and read it back. Both hosts returned 8 and allowed selection of row 101 after `/$explorer/_blazor` reconnected without a reload.

**Limits:** synthetic in-memory UI and forced socket close. No encoded AMQP boundary, circuit expiry, screen reader, installed tool or security/disabled-mode tests. The prototype always mounted the branch. Docker ran the mounted publish output. Keep payloads out of single inbound hub events; enforce encoded message limits separately.
