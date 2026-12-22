# Third-party components

Third-party code retains its original copyright and licence terms.

## Components checked into this repository

The offline Explorer includes a generated [JSON editor bundle](src/ServiceBusLite.Explorer/wwwroot/json-editor.js).
Its opening comment contains the package names, versions, copyright statements
and full MIT licence text for the bundled CodeMirror, Lezer and other modules.
Preserve that comment in source copies and built distributions.

The [lockfile](tools/json-editor/package-lock.json) records the build inputs.
The [build script](tools/json-editor/build.mjs) extracts notices from the
packages that contribute to the bundle and stops for review if a licence changes.
Follow the [rebuild instructions](tools/json-editor/README.md) and compare the
generated file with the committed copy.

## Dependencies resolved during a build

The [.NET tool](src/ServiceBusLite/ServiceBusLite.csproj) and
[Aspire hosting library](src/ServiceBusLite.Aspire.Hosting/ServiceBusLite.Aspire.Hosting.csproj)
have separate dependency graphs. The [private rehearsal](tools/release/README.md)
generates versioned NuGet inventories and licence reports for each package.
Review file-based licences, including those for the bundled SQLite native
library and Fractions, alongside licence expressions and upstream notices.

The [Dockerfile](Dockerfile) pins Microsoft .NET build and runtime images.
Review the runtime image's OS packages, .NET terms and included notices for
each target architecture. The NuGet inventory does not cover base image layers.

This index describes the source tree. Complete the [distribution review](docs/release.md)
for the actual contents of each binary, package and image before publishing it.
