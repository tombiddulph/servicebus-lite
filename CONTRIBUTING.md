# Contributing to servicebus-lite

Please follow the [Code of Conduct](CODE_OF_CONDUCT.md) in all project spaces.

For suspected vulnerabilities, use the [private reporting process](SECURITY.md).
For other changes, search existing issues first, discuss substantial work before
implementing it, and review the [project scope](docs/scope.md) and
[tested SDK scenarios](docs/compatibility.md).

Only submit work you have the right to contribute. Contributions are covered by
Section 5 of the [Apache License, Version 2.0](LICENSE). Preserve existing
copyright and licence notices and identify any third-party material.

## Reproduce safely and clean-room rules

Reproduce issues on a disposable local instance with synthetic data and dummy
credentials, following the [local safety limits](SECURITY.md#local-safety-limits).
Never point a reproduction at a live namespace, and exclude real configuration,
logs, captures, and databases from reports.

Follow the [clean-room policy](docs/design/architecture.md#clean-room-policy).
Cite public specifications, documentation, or open-source SDK code for protocol
changes, and describe observed behaviour in your own words. Exclude proprietary
artefacts, decompiled code, and private tracker links.

## Test from the repository root

Install the exact SDK pinned in [global.json](global.json) for reproducible
Native AOT builds (`dotnet --list-sdks` shows installed versions) and run
the solution tests (including .NET SDK conformance):

```sh
dotnet test -c Release
```

For a focused broker test run during development:

```sh
dotnet test tests/ServiceBusLite.Tests -c Release
```

The solution run does not include browser tests or other languages’ SDK suites;
check the [test workflow](.github/workflows/test.yml) for additional checks. Add
a regression test for every bug fix and update documentation for user-visible
changes.

## Preview the documentation

Edit guides in `docs/` and the Astro Starlight site in `tools/docs/`. With
Node.js 24 installed, run these commands from the repository root:

```sh
npm ci --prefix tools/docs --ignore-scripts
npm run build --prefix tools/docs
npm run preview --prefix tools/docs
```

Open `/servicebus-lite/` on the local server. Rebuild after editing to refresh
the preview and its search index.

## Sign commits and verify before pushing

Copy your GitHub noreply address from **Settings → Emails**, configure a
[commit signing key](https://docs.github.com/en/authentication/managing-commit-signature-verification/signing-commits),
and register the public key with GitHub. In your clone, set your local address
before committing:

```sh
git config --local user.email 'YOUR_GITHUB_NOREPLY_ADDRESS'
git var GIT_AUTHOR_IDENT
git var GIT_COMMITTER_IDENT
git commit -S -m "Describe the change"
git log -1 --show-signature --format=fuller
```

Before opening or updating a pull request, check whitespace and commit
signatures across your branch:

```sh
git diff --check origin/main...HEAD
git rev-list origin/main..HEAD | xargs -r git verify-commit
```

Local SSH signature verification requires `gpg.ssh.allowedSignersFile`. Confirm
that GitHub marks every commit **Verified** and that commit trailers contain no
personal email addresses.

Keep pull requests focused. Explain the behaviour change, tests run, remaining
limits, and any impact on local safety defaults.
