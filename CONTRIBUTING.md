# Contributing to servicebus-lite

Please follow the [code of conduct](CODE_OF_CONDUCT.md) in all project spaces.

For suspected vulnerabilities, follow the [private reporting instructions](SECURITY.md).
For other changes, search existing issues first. Discuss substantial changes
before implementation and check the [project scope](docs/scope.md) and
[tested SDK scenarios](docs/compatibility.md).

Only submit work you have the right to contribute. Contributions are covered
by Section 5 of the [Apache License, Version 2.0](LICENSE). Preserve existing
copyright and licence notices and identify any third-party material.

## Reproduce safely

Use a disposable local instance with synthetic messages, entity names and
credentials. Keep the default loopback bindings. AMQP accepts unchecked
credentials by default, and HTTP administration is unauthenticated. Never
point a reproduction at a live namespace. Share a minimal example you wrote
for the report; leave out real configuration, logs, captures and databases.

Follow the [clean-room policy](docs/architecture.md#clean-room-policy).
Cite public specifications, documentation or open-source SDK code for protocol
changes. Describe observed behavior in your own words. Exclude proprietary
artifacts, decompiled code and private tracker links.

## Test from the repository root

Install a stable .NET 11 SDK compatible with [global.json](global.json).
Run the solution tests, including .NET SDK conformance:

```sh
dotnet test -c Release
```

For a focused broker test run during development:

```sh
dotnet test tests/ServiceBusLite.Tests -c Release
```

The solution run covers neither browser tests nor other languages’ SDK suites.
Check the [test workflow](.github/workflows/test.yml) for relevant additional
checks. Add a regression test for a bug fix and update documentation for
user-visible changes.

[Dependabot](.github/dependabot.yml) checks the five Service Bus client
manifests and GitHub Actions weekly. Review each proposed version separately.
Keep lockfiles and related pins consistent, check the release notes for
transport and retry changes, and update the [compatibility matrix](docs/compatibility.md#sdks)
with the tests actually run. Keep actions pinned to full commit SHAs.
Updates require review; the repository has no automatic merge workflow.

When changing an action, update the [workflow lockfile](.github/workflows/actions.lock)
from the repository root with GitHub's CLI extension:

```sh
gh extension install github/gh-actions-lock  # once
gh actions-lock --no-narrow
gh actions-lock --verify
```

Review the locked commits, release tags and repository IDs alongside the
workflow changes. The `sha-as-ref` warnings reflect our explicit SHA pins.
Investigate other warnings and resolve verification errors before merging.
Commit the generated lockfile with the workflow changes; never edit it by hand.

## Sign commits and protect your email

Copy your GitHub-provided noreply address from **Settings → Emails**.
Configure a [commit signing key](https://docs.github.com/en/authentication/managing-commit-signature-verification/signing-commits)
and register the public key with GitHub. In your clone, replace the placeholder
below with your own address before committing:

```sh
git config --local user.email 'YOUR_GITHUB_NOREPLY_ADDRESS'
git var GIT_AUTHOR_IDENT
git var GIT_COMMITTER_IDENT
git commit -S -m "Describe the change"
git log -1 --show-signature --format=fuller
```

Check both identities and the signature on every commit before pushing.
SSH signature verification locally requires a configured `gpg.ssh.allowedSignersFile`.
Confirm that GitHub marks the commits **Verified**. Signing publishes commit
metadata, so also check trailers for personal email addresses.

Keep each pull request focused. Explain the behavior change, tests run,
remaining limits and any impact on local safety defaults.
