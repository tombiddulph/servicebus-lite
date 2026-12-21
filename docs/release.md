# Local release checks

Run these checks on a clean checkout of the candidate commit. Record its SHA, operating system, architecture, `dotnet --info`, Docker platform and browser version with the results in [#147](https://github.com/tombiddulph/servicebus-lite/issues/147). Use synthetic data on an isolated machine. Keep raw logs, payloads, credentials and database files out of published artifacts.

## Standalone broker

- [ ] Confirm the **Test** workflow passes the Release build, .NET tests and both installed-tool SDK smoke tests (Python and JavaScript). Record any opt-in skips.
- [ ] Run the **Integration → browser** lane. Review [origin and host checks](browser-safety.md), [keyboard and manual accessibility checks](explorer-accessibility.md) and [large-backlog measurements](management-performance.md).
- [ ] Run **Integration → oci** or [the offline artifact smoke](../tests/artifacts-smoke.sh) with Docker and the [pinned Chromium install](../tests/ServiceBusLite.UI.Tests/README.md). Use an unprivileged account on Linux. Verify the published executable, installed tool and non-root image, including disabled Explorer and separate writable storage.
- [ ] Check the manifest against the tool package, assembly version, image label and hosting package. Inspect the package contents, dependency versions and licenses. Run the [local automation example](management-api.md) and [recovery walkthrough](management-ui.md).

## Aspire integration

- [ ] Run **Integration → aspire** or `bash tests/aspire-smoke.sh` with Docker. Verify the packed tool, isolated AppHosts, dynamic endpoints and container client. Check the [generated APIs](aspire-exports.md) for every advertised language.
- [ ] Follow the [orders sample](../samples/Aspire/README.md) from a fresh directory. Confirm the worker accepts the correction and the original remains in the DLQ.

The local `0.1.0-preview.1` checks cover Windows x64, Linux amd64 containers, .NET SDK 11.0.101 and Aspire 17.0.2. Record separate evidence before claiming other platforms. Linux host read-only installation, manual assistive technology checks and a distribution license decision remain release gates. Publishing packages or images requires release-owner approval.
