# Third-party components

Third-party code retains its original copyright and licence terms.

## Components checked into this repository

The offline Explorer includes a generated [JSON editor bundle](src/ServiceBusLite.Explorer/wwwroot/json-editor.js).
Its opening comment contains the package names, versions, copyright statements
and full MIT licence text for the 16 bundled CodeMirror, Lezer and support
modules. Preserve that comment in source copies and built distributions.
Apart from that generated bundle, no vendored third-party source or binary is
tracked in this repository.

The [lockfile](tools/json-editor/package-lock.json) records the build inputs,
which are MIT-licensed; esbuild and its optional platform packages are used
only to build the bundle and are not shipped in it.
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
The test-only [Functions image](tests/functions/Dockerfile) additionally pins a
Microsoft Azure Functions .NET isolated runtime image and restores more NuGet
packages.

## Test, sample and CI dependencies

These dependencies are not part of the published tool, Aspire package or OCI
image, but are resolved by tests, samples and CI. Include them when reviewing
a test image, test tool or source distribution:

- Additional .NET projects and single-file `#:package` probes under `tests/`,
  `samples/` and [tools/TraceReference.cs](tools/TraceReference.cs) restore
  NuGet packages beyond the tool and Aspire graphs; projects pin direct
  references only, so record the restored transitive graph.
- JavaScript smoke tests use the locked
  [tests/javascript/package-lock.json](tests/javascript/package-lock.json)
  (`@azure/service-bus` and transitive packages: mostly MIT, with
  BSD-3-Clause, ISC, 0BSD and Apache-2.0 components).
- Python smoke tests install [tests/python/requirements.txt](tests/python/requirements.txt),
  which pins only `azure-servicebus`; transitive packages are resolved from
  PyPI at install time and must be recorded for each run.
- Java SDK tests use [tests/java/pom.xml](tests/java/pom.xml) (Azure SDK and
  Netty native libraries plus test-scoped JUnit under EPL-2.0). There is no
  Maven dependency lock; use `mvn dependency:tree` to record resolved versions.
- Go SDK tests use [tests/go/go.mod](tests/go/go.mod) and
  [tests/go/go.sum](tests/go/go.sum), pinning Azure SDK and Go modules under
  MIT, Apache-2.0, BSD and ISC licences.

The [workflows](.github/workflows/) pin GitHub Actions by commit in
[actions.lock](.github/workflows/actions.lock); these are CI inputs only.

This index describes the source tree. Complete the [distribution review](docs/release.md)
for the actual contents of each binary, package and image before publishing it.
Dependency advisory status and resolved transitive versions can change without
editing this file, so recheck them for each candidate.
