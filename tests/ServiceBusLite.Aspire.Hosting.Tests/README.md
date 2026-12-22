# Running the hosting tests

`dotnet test tests/ServiceBusLite.Aspire.Hosting.Tests -c Release -warnaserror`
checks the resource model, reference injection and publish rejection without Docker.

Run `dotnet run --file tests/integration.cs -c Release -- aspire` from the repository root to test the packed
library with Docker. It uses a temporary feed, package cache and image tag.

To include the Docker test, run these commands from the repository root in Bash.
Use an absolute path for the Aspire 17 bundle. If you already have a local
`servicebus-lite` image, set `SERVICEBUSLITE_TEST_IMAGE_TAG` to its tag and skip the build.

```sh
docker build -t servicebus-lite:local .
bundle_root="$(mktemp -d)"
ASPIRE_LAYOUT_PATH="$bundle_root" dotnet tool exec --yes Aspire.Cli@17.0.2 -- setup --install-path "$bundle_root"
ASPIRE_DCP_PATH="$bundle_root/bundle/dcp" \
ASPIRE_DASHBOARD_PATH="$bundle_root/bundle/dashboard" \
SERVICEBUSLITE_TEST_IMAGE_TAG=local \
dotnet test tests/ServiceBusLite.Aspire.Hosting.Tests -c Release -warnaserror
```

The test starts a healthy broker and one with a deliberately missing configuration
file. It checks both dependents' startup states and uses the official .NET SDK for
queue CRUD and message settlement. Aspire removes its containers on disposal.
The extracted CLI bundle can be removed after the run.
