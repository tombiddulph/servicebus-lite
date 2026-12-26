# Running the hosting tests

Run the unit tests (resource model, reference injection and publish rejection; no Docker required):

```sh
dotnet test tests/ServiceBusLite.Aspire.Hosting.Tests -c Release -warnaserror
```

To additionally exercise the bundled Explorer, set
`SERVICEBUSLITE_TEST_EXPLORER_IMAGE` to the name of a locally built image tagged
`latest` and provide the same Aspire bundle paths above.

## Docker integration tests

**Preferred:** run the integration harness from the repository root to pack and test the library with Docker using a temporary feed, package cache and image tag:

```sh
dotnet run --file tests/integration.cs -c Release -- aspire
```

Alternatively, run the Docker tests directly from this project in Bash using an absolute path for the Aspire 17 bundle. Set `SERVICEBUSLITE_TEST_IMAGE_TAG` to reuse an existing local image and skip `docker build`:

```sh
docker build -t servicebus-lite:local .
bundle_root="$(mktemp -d)"
ASPIRE_LAYOUT_PATH="$bundle_root" dotnet tool exec --yes Aspire.Cli@17.0.2 -- setup --install-path "$bundle_root"
ASPIRE_DCP_PATH="$bundle_root/bundle/dcp" \
ASPIRE_DASHBOARD_PATH="$bundle_root/bundle/dashboard" \
SERVICEBUSLITE_TEST_IMAGE_TAG=local \
dotnet test tests/ServiceBusLite.Aspire.Hosting.Tests -c Release -warnaserror
```
