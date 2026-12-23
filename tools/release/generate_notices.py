#!/usr/bin/env python3
"""Verify and render bundled third-party notices for Service Bus Lite.

This script is intentionally local and deterministic. It checks the ServiceBusLite
restore graph and local NuGet package cache against a pinned manifest, extracts
the licence/notice files shipped by those packages, and renders
THIRD-PARTY-NOTICES.md. It does not contact the network or publish anything.

Usage:
  python3 tools/release/generate_notices.py --assets <project.assets.json> --check
  python3 tools/release/generate_notices.py --assets <project.assets.json> --write
"""

from __future__ import annotations

import argparse
import hashlib
from itertools import islice
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NOTICES_PATH = ROOT / "THIRD-PARTY-NOTICES.md"
EDITOR_BUNDLE = ROOT / "src" / "ServiceBusLite.Explorer" / "wwwroot" / "json-editor.js"

# Upstream licence/notice files used where the NuGet package itself does not ship
# a licence file. These were retrieved from the exact tags/commits below and
# verified by SHA-256. The Apache-2.0 and MIT texts are reproduced below from the
# verified sources; SQLitePCLRaw's NOTICE.TXT is included verbatim because it is
# an upstream attribution notice.
UPSTREAM_AMQP_LICENSE = {
    "url": "https://raw.githubusercontent.com/Azure/amqpnetlite/v2.5.5/license.txt",
    "sha256": "5e3400b93bbb099e83e52bab885e7441750673c21f97988ca3f1240639b63283",
}
UPSTREAM_SPL_LICENSE = {
    "url": "https://raw.githubusercontent.com/ericsink/SQLitePCL.raw/ed046114d5a30534e13294d94d78eb73de896ad4/LICENSE.TXT",
    "sha256": "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30",
}
UPSTREAM_SPL_NOTICE = {
    "url": "https://raw.githubusercontent.com/ericsink/SQLitePCL.raw/ed046114d5a30534e13294d94d78eb73de896ad4/NOTICE.TXT",
    "sha256": "5a1ab2f670f86dd2f8d42e40a8459cc278ca6d5225a7e2a5fa3ea0184396a6d9",
}
UPSTREAM_DOTNET_LICENSE = {
    "url": "https://raw.githubusercontent.com/dotnet/dotnet/d203efbcc95e6e682202de9bfe890a1bfd20a3f9/LICENSE.TXT",
    "sha256": "ae48df11a335dc1a615f4f938b69cba73bcf4485c4f97af49b38efb0f216353b",
}

# Verified verbatim from UPSTREAM_DOTNET_LICENSE["url"].
MIT_TEXT = """The MIT License (MIT)

Copyright (c) .NET Foundation and Contributors

All rights reserved.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE."""

# Verified verbatim from UPSTREAM_SPL_NOTICE["url"].
SQLITEPCLRAW_NOTICE = """
----------------------------------------------------------------
Copyright on SQLitePCLRaw
----------------------------------------------------------------

Version prior to 2.0 were labeled with the copyright owned by
Zumero.  In 2.0, this changed to SourceGear.  There is no legal
distinction, as Zumero is simply a dba name for SourceGear.

And in either case, the open source license remains the same,
Apache v2.

----------------------------------------------------------------
License for SQLite
----------------------------------------------------------------

** The author disclaims copyright to this source code.  In place of
** a legal notice, here is a blessing:
**
**    May you do good and not evil.
**    May you find forgiveness for yourself and forgive others.
**    May you share freely, never taking more than you give.
**


----------------------------------------------------------------
License for MS Open Tech
----------------------------------------------------------------

// Copyright © Microsoft Open Technologies, Inc.
// All Rights Reserved
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy
// of the License at\x20
// http://www.apache.org/licenses/LICENSE-2.0
//\x20
// THIS CODE IS PROVIDED ON AN *AS IS* BASIS, WITHOUT WARRANTIES OR CONDITIONS
// OF ANY KIND, EITHER EXPRESS OR IMPLIED, INCLUDING WITHOUT LIMITATION ANY
// IMPLIED WARRANTIES OR CONDITIONS OF TITLE, FITNESS FOR A PARTICULAR PURPOSE,
// MERCHANTABLITY OR NON-INFRINGEMENT.
//\x20
// See the Apache 2 License for the specific language governing permissions and
// limitations under the License.


"""

# Exact ServiceBusLite target dependency graph for this candidate. Update this
# manifest, the upstream source provenance and the checked-in notices whenever a
# dependency changes, and review any new licence and attribution requirements.
PACKAGES = {
    "AMQPNetLite": {
        "version": "2.5.5",
        "license": "Apache-2.0",
        "authors": "xinchen",
        "copyright": "Copyright 2014",
        "role": "Runtime `Amqp.Net.dll`.",
        "source": "Upstream repository `v2.5.5` `license.txt` (Apache-2.0 terms; no package licence file).",
    },
    "Microsoft.AspNetCore.App.Internal.Assets": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Build/static-web assets: `wwwroot/_framework/blazor.server.js`, `blazor.web.js` and their map/precompressed files.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT`; MIT text from `dotnet/dotnet` at `d203efbcc95e6e682202de9bfe890a1bfd20a3f9` `LICENSE.TXT`.",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": "c7448ed684305802981ef06c3eb142eeac58a48ffc98e8789a010b75fa07f123"
        },
    },
    "Microsoft.Data.Sqlite": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Runtime meta-package (`lib/net10.0/_._`); brings `Microsoft.Data.Sqlite.Core` and the SQLitePCLRaw bundle.",
        "source": "MIT text from `dotnet/dotnet` at `d203efbcc95e6e682202de9bfe890a1bfd20a3f9` `LICENSE.TXT` (no package licence file).",
    },
    "Microsoft.Data.Sqlite.Core": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Runtime `Microsoft.Data.Sqlite.dll`.",
        "source": "MIT text from `dotnet/dotnet` at `d203efbcc95e6e682202de9bfe890a1bfd20a3f9` `LICENSE.TXT` (no package licence file).",
    },
    "OpenTelemetry": {
        "version": "1.22.0",
        "license": "Apache-2.0",
        "authors": "OpenTelemetry Authors",
        "copyright": "Copyright The OpenTelemetry Authors",
        "role": "Runtime `OpenTelemetry.dll`.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files": {
            "LICENSE.TXT": "1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6",
            "THIRD-PARTY-NOTICES.TXT": "3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3",
        },
    },
    "OpenTelemetry.Api": {
        "version": "1.22.0",
        "license": "Apache-2.0",
        "authors": "OpenTelemetry Authors",
        "copyright": "Copyright The OpenTelemetry Authors",
        "role": "Runtime `OpenTelemetry.Api.dll`.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (identical to the other OpenTelemetry packages).",
        "local_files": {
            "LICENSE.TXT": "1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6",
            "THIRD-PARTY-NOTICES.TXT": "3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3",
        },
    },
    "OpenTelemetry.Api.ProviderBuilderExtensions": {
        "version": "1.22.0",
        "license": "Apache-2.0",
        "authors": "OpenTelemetry Authors",
        "copyright": "Copyright The OpenTelemetry Authors",
        "role": "Runtime `OpenTelemetry.Api.ProviderBuilderExtensions.dll`.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (identical to the other OpenTelemetry packages).",
        "local_files": {
            "LICENSE.TXT": "1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6",
            "THIRD-PARTY-NOTICES.TXT": "3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3",
        },
    },
    "OpenTelemetry.Exporter.OpenTelemetryProtocol": {
        "version": "1.22.0",
        "license": "Apache-2.0",
        "authors": "OpenTelemetry Authors",
        "copyright": "Copyright The OpenTelemetry Authors",
        "role": "Runtime `OpenTelemetry.Exporter.OpenTelemetryProtocol.dll`.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (identical to the other OpenTelemetry packages).",
        "local_files": {
            "LICENSE.TXT": "1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6",
            "THIRD-PARTY-NOTICES.TXT": "3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3",
        },
    },
    "SQLite": {
        "version": "3.53.4",
        "license": "Public Domain (`LICENSE.txt` file)",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2026 SourceGear, LLC",
        "role": "Native SQLite (`e_sqlite3`) runtime assets for the supported RIDs under `runtimes/`.",
        "source": "Package `LICENSE.txt` (`SQLite is Public Domain`); package nuspec declares the file licence and SourceGear copyright.",
        "local_files": {
            "LICENSE.txt": "99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95"
        },
    },
    "SQLitePCLRaw.bundle_e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2026 SourceGear, LLC",
        "role": "Runtime meta-package (no runtime assets in this target); brings `SQLite` and `SQLitePCLRaw.config.e_sqlite3`.",
        "source": "Upstream repository `v3.0.5` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.config.e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2026 SourceGear, LLC",
        "role": "Runtime `SQLitePCLRaw.batteries_v2.dll`; brings `SQLitePCLRaw.provider.e_sqlite3`.",
        "source": "Upstream commit `96043b8cff323f21919df86a431c136655d81b4a` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.core": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2025 SourceGear, LLC",
        "role": "Runtime `SQLitePCLRaw.core.dll`.",
        "source": "Upstream `v3.0.5` commit `ed046114d5a30534e13294d94d78eb73de896ad4` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.provider.e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2025 SourceGear, LLC",
        "role": "Runtime `SQLitePCLRaw.provider.e_sqlite3.dll`.",
        "source": "Upstream `v3.0.5` commit `ed046114d5a30534e13294d94d78eb73de896ad4` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
}


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def normalize(text: str) -> str:
    return "\n".join(line.rstrip() for line in text.splitlines()).rstrip() + "\n"


def fence(text: str) -> str:
    if "```" in text or "~~~" in text:
        raise SystemExit("notice text contains an unsafe Markdown fence marker")
    return "```text\n" + normalize(text) + "```\n"


def read_nuspec(package_dir: Path) -> dict[str, str]:
    nuspecs = sorted(package_dir.glob("*.nuspec"))
    if len(nuspecs) != 1:
        raise SystemExit(f"Expected one nuspec in {package_dir}, found {len(nuspecs)}")
    root = ET.parse(nuspecs[0]).getroot()
    ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
    metadata = root.find(f"{ns}metadata")
    if metadata is None:
        raise SystemExit(f"Nuspec has no metadata: {nuspecs[0]}")

    def child(name: str) -> str:
        element = metadata.find(f"{ns}{name}")
        return (element.text or "").strip() if element is not None else ""

    license_element = metadata.find(f"{ns}license")
    license_value = ""
    license_type = ""
    if license_element is not None:
        license_type = license_element.attrib.get("type", "")
        license_value = (license_element.text or "").strip()
    return {
        "id": child("id"),
        "version": child("version"),
        "authors": child("authors"),
        "copyright": child("copyright"),
        "licenseType": license_type,
        "license": license_value,
    }


def verify_assets(assets_path: Path, packages: Path) -> None:
    import json

    data = json.loads(assets_path.read_text(encoding="utf-8"))
    restored = {
        name.split("/", 1)[0]: name.split("/", 1)[1]
        for name, library in data.get("libraries", {}).items()
        if library.get("type") == "package"
    }
    expected = {name: info["version"] for name, info in PACKAGES.items()}
    if restored != expected:
        missing = sorted(set(expected) - set(restored))
        extra = sorted(set(restored) - set(expected))
        wrong = sorted(
            f"{name} {restored[name]} != {expected[name]}"
            for name in set(expected) & set(restored)
            if expected[name] != restored[name]
        )
        raise SystemExit(
            "Restore graph does not match the pinned notice manifest: "
            f"missing={missing} extra={extra} version_mismatch={wrong}"
        )
    restore_packages = Path(data["project"]["restore"]["packagesPath"]).resolve()
    if restore_packages != packages.resolve():
        raise SystemExit(
            f"Assets packages path {restore_packages} does not match --packages {packages.resolve()}"
        )


def verify_packages(packages: Path) -> dict[str, dict[str, str]]:
    texts: dict[str, dict[str, str]] = {}
    for name, expected in PACKAGES.items():
        package_dir = packages / name.lower() / expected["version"]
        if not package_dir.is_dir():
            raise SystemExit(f"Missing local package directory: {package_dir}")
        metadata = read_nuspec(package_dir)
        if metadata["id"] != name or metadata["version"] != expected["version"]:
            raise SystemExit(f"Nuspec identity mismatch in {package_dir}: {metadata}")
        if name == "SQLite":
            if metadata["licenseType"] != "file" or metadata["license"] != "LICENSE.txt":
                raise SystemExit(
                    f"Licence change for {name} {expected['version']}: {metadata}"
                )
        elif metadata["licenseType"] != "expression" or metadata["license"] != expected["license"]:
            raise SystemExit(
                f"Licence change for {name} {expected['version']}: "
                f"{metadata['licenseType']}/{metadata['license']!r}"
            )
        for field in ("authors", "copyright"):
            if metadata[field] != expected[field]:
                raise SystemExit(
                    f"{field} change for {name} {expected['version']}: "
                    f"{metadata[field]!r} != {expected[field]!r}"
                )
        for filename, expected_hash in expected.get("local_files", {}).items():
            path = package_dir / filename
            if not path.is_file():
                raise SystemExit(f"Missing expected package file: {path}")
            digest = sha256_file(path)
            if digest != expected_hash:
                raise SystemExit(f"Hash mismatch for {path}: {digest} != {expected_hash}")
            texts.setdefault(name, {})[filename] = normalize(
                path.read_text(encoding="utf-8", errors="strict")
            )
    return texts


def editor_packages() -> list[str]:
    source = EDITOR_BUNDLE.read_text(encoding="utf-8")
    header = source.split("*/", 1)[0]
    names = []
    for line in header.splitlines():
        match = re.fullmatch(r"(@?[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)?) (\d+\.\d+\.\d+)", line.strip())
        if match:
            names.append(f"{match.group(1)} {match.group(2)}")
    if not names:
        raise SystemExit(f"No embedded JS package notices found in {EDITOR_BUNDLE}")
    return names


def render(packages: Path) -> str:
    if sha256_bytes(MIT_TEXT.encode("utf-8")) != UPSTREAM_DOTNET_LICENSE["sha256"]:
        raise SystemExit("Embedded MIT text no longer matches its verified upstream hash")
    if sha256_bytes(SQLITEPCLRAW_NOTICE.encode("utf-8")) != UPSTREAM_SPL_NOTICE["sha256"]:
        raise SystemExit("Embedded SQLitePCLRaw notice no longer matches its verified upstream hash")
    # Read shared texts from the local OpenTelemetry package and verify hashes.
    otel_license = packages / "opentelemetry" / "1.22.0" / "LICENSE.TXT"
    otel_notices = packages / "opentelemetry" / "1.22.0" / "THIRD-PARTY-NOTICES.TXT"
    apache_text = normalize(otel_license.read_text(encoding="utf-8"))
    otel_notice_text = normalize(otel_notices.read_text(encoding="utf-8"))

    sqlite_license = normalize(
        (packages / "sqlite" / "3.53.4" / "LICENSE.txt").read_text(encoding="utf-8")
    )
    aspnet_notices = normalize(
        (
            packages
            / "microsoft.aspnetcore.app.internal.assets"
            / "11.0.1"
            / "THIRD-PARTY-NOTICES.TXT"
        ).read_text(encoding="utf-8")
    )
    js_packages = editor_packages()

    rows = []
    for name in sorted(PACKAGES, key=str.lower):
        info = PACKAGES[name]
        rows.append(
            f"| `{name}` | {info['version']} | {info['license']} | {info['role']} |"
        )
    package_table = "\n".join(rows)

    source_rows = [
        "| Package(s) | Package licence metadata / copyright | Verified licence and notice source(s) | SHA-256 of source file(s) |",
        "| --- | --- | --- | --- |",
        f"| `AMQPNetLite` 2.5.5 | `Apache-2.0`; `Copyright 2014` | Upstream tag `v2.5.5` [`license.txt`]({UPSTREAM_AMQP_LICENSE['url']}) | `{UPSTREAM_AMQP_LICENSE['sha256']}` |",
        f"| `Microsoft.AspNetCore.App.Internal.Assets` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `THIRD-PARTY-NOTICES.TXT`; upstream `dotnet/dotnet` [`LICENSE.TXT`]({UPSTREAM_DOTNET_LICENSE['url']}) at `d203efbcc95e6e682202de9bfe890a1bfd20a3f9` | Notices `c7448ed684305802981ef06c3eb142eeac58a48ffc98e8789a010b75fa07f123`; MIT `{UPSTREAM_DOTNET_LICENSE['sha256']}` |",
        f"| `Microsoft.Data.Sqlite` / `Microsoft.Data.Sqlite.Core` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Upstream `dotnet/dotnet` [`LICENSE.TXT`]({UPSTREAM_DOTNET_LICENSE['url']}) at `d203efbcc95e6e682202de9bfe890a1bfd20a3f9` (no package licence file) | `{UPSTREAM_DOTNET_LICENSE['sha256']}` |",
        "| `OpenTelemetry` / `OpenTelemetry.Api` / `OpenTelemetry.Api.ProviderBuilderExtensions` / `OpenTelemetry.Exporter.OpenTelemetryProtocol` 1.22.0 | `Apache-2.0`; `Copyright The OpenTelemetry Authors` | Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (identical in all four packages) | License `1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6`; notices `3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3` |",
        "| `SQLite` 3.53.4 | File licence `LICENSE.txt` (`SQLite is Public Domain`); `Copyright 2014-2026 SourceGear, LLC` | Package `LICENSE.txt` | `99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95` |",
        f"| `SQLitePCLRaw.bundle_e_sqlite3` / `SQLitePCLRaw.config.e_sqlite3` / `SQLitePCLRaw.core` / `SQLitePCLRaw.provider.e_sqlite3` 3.0.5 | `Apache-2.0`; `Copyright 2014-2026 SourceGear, LLC` (bundle/config) or `Copyright 2014-2025 SourceGear, LLC` (core/provider) | Upstream `SQLitePCL.raw` [`LICENSE.TXT`]({UPSTREAM_SPL_LICENSE['url']}) and [`NOTICE.TXT`]({UPSTREAM_SPL_NOTICE['url']}); commit `ed046114d5a30534e13294d94d78eb73de896ad4` (`v3.0.5`) and commit `96043b8cff323f21919df86a431c136655d81b4a` (config) | License `{UPSTREAM_SPL_LICENSE['sha256']}`; notice `{UPSTREAM_SPL_NOTICE['sha256']}` |",
    ]
    source_table = "\n".join(source_rows)

    js_list = "\n".join(f"- `{item}`" for item in js_packages)

    return f"""# Third-party notices

Service Bus Lite itself is licensed under the [Apache License, Version 2.0](LICENSE).
Third-party components retain their original copyright and licence terms.

This file contains the bundled redistribution notices for the
`ServiceBusLite` .NET tool and for the same broker application payload copied into
the OCI image. It is generated and checked by
[`tools/release/generate_notices.py`](tools/release/generate_notices.py) from the
local NuGet package cache and verified upstream licence files. It does not replace
the release-owner review or the [distribution review](docs/maintainers/release-runbook.md).

## What is bundled

The `ServiceBusLite` tool project restores exactly these 13 NuGet packages for
`net11.0`. Their runtime assets, static web assets and native SQLite binaries are
copied into the tool package and into the framework-dependent publish output that
the `Dockerfile` copies into `/app` for the OCI image. Direct project assemblies
(`ServiceBusLite*`) are project code under the repository's Apache-2.0 licence.

| Package | Version | Declared licence | Bundled role in the tool and OCI application layer |
| --- | --- | --- | --- |
{package_table}

Meta-packages with no runtime asset in this target are listed because they are
part of the restored dependency graph and their licence metadata is part of the
inventory. The offline JSON editor bundle is a repository file rather than a NuGet
package; its embedded notices are described below.

### Verified sources and hashes

Hashes are SHA-256 of the exact source bytes. Where a package did not contain a
licence file, the listed upstream repository file at the exact tag/commit was
used; no copyright or licence text was inferred from package names alone.

{source_table}

## Required licence texts and notices

### Apache License 2.0

Applies to `AMQPNetLite`, the four `SQLitePCLRaw.*` packages and the four
`OpenTelemetry*` packages. The complete Apache-2.0 terms reproduced below are the
exact `LICENSE.TXT` shipped in the OpenTelemetry packages
(`1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6`). The verified
upstream `SQLitePCLRaw` `LICENSE.TXT` has the same terms and
`cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30`. The verified
upstream `AMQPNetLite` `v2.5.5` `license.txt` contains the same Apache-2.0 sections
1–9 with different leading indentation and omits the appendix
(`5e3400b93bbb099e83e52bab885e7441750673c21f97988ca3f1240639b63283`).

{fence(apache_text)}
### SQLitePCLRaw NOTICE.TXT

Shipped upstream for the `SQLitePCLRaw.*` 3.0.5 packages (verified SHA-256
`5a1ab2f670f86dd2f8d42e40a8459cc278ca6d5225a7e2a5fa3ea0184396a6d9`). It supplies the
SQLitePCLRaw copyright/name history, the SQLite public-domain blessing and the
Microsoft Open Technologies attribution.

{fence(SQLITEPCLRAW_NOTICE)}
### OpenTelemetry third-party notices

The four `OpenTelemetry*` 1.22.0 packages ship the same `THIRD-PARTY-NOTICES.TXT`
(verified SHA-256 `3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3`).
It contains the MIT notice for .NET and the Apache-2.0 notice for gRPC for .NET.

{fence(otel_notice_text)}
### MIT License

Applies to `Microsoft.Data.Sqlite`, `Microsoft.Data.Sqlite.Core` and
`Microsoft.AspNetCore.App.Internal.Assets` (all 11.0.1). Their package metadata
declares `MIT` and prints `© Microsoft Corporation. All rights reserved.`. The
full MIT permission text below is from the verified `dotnet/dotnet` repository
`LICENSE.TXT` at commit `d203efbcc95e6e682202de9bfe890a1bfd20a3f9`
(`ae48df11a335dc1a615f4f938b69cba73bcf4485c4f97af49b38efb0f216353b`).

{fence(MIT_TEXT)}
### Microsoft.AspNetCore.App.Internal.Assets THIRD-PARTY-NOTICES.TXT

`Microsoft.AspNetCore.App.Internal.Assets` 11.0.1 ships this notice file with its
Blazor static web assets (verified SHA-256
`c7448ed684305802981ef06c3eb142eeac58a48ffc98e8789a010b75fa07f123`). It is reproduced
in full.

{fence(aspnet_notices)}
### SQLite public-domain notice

`SQLite` 3.53.4 ships `LICENSE.txt` as its file-based licence (verified SHA-256
`99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95`). The package
metadata records `Copyright 2014-2026 SourceGear, LLC` for the native builds.

{fence(sqlite_license)}
### Offline JavaScript editor bundle

`src/ServiceBusLite.Explorer/wwwroot/json-editor.js` is checked in already built
and is copied to `wwwroot/_content/ServiceBusLite.Explorer/json-editor.js` in the
published output. Its opening comment embeds the package name, version, copyright
line and full MIT licence text for each of these {len(js_packages)} modules:

{js_list}

Preserve that opening comment in source copies and in built distributions. The
bundle is produced by [tools/json-editor/build.mjs](tools/json-editor/build.mjs),
which fails the build if a contributing package is not MIT; the locked build inputs
and rebuild steps are in [tools/json-editor/README.md](tools/json-editor/README.md).
The 16 MIT texts are kept inside the bundle itself and are not repeated here.

## Not bundled in the tool or OCI application layer

- **Embedded testing library:** `ServiceBusLite.Testing` contains the test host
  and the project's broker, management and Explorer assemblies. The consuming
  project restores Azure.Messaging.ServiceBus and the other NuGet dependencies
  separately. Review the Testing dependency inventory for their licence terms.
- **Aspire hosting library:** `src/ServiceBusLite.Aspire.Hosting` is a separate
  dependency-only NuGet library. It declares `Aspire.Hosting` 17.0.2 and
  `YamlDotNet` 18.1.2 (plus transitive dependencies resolved by the consuming
  AppHost), but none of those packages are bundled in the `ServiceBusLite` .NET
  tool or the OCI image. Their licences and notices are not part of the bundled
  set above; review them separately for the Aspire package and each AppHost or
  consumer application. The private rehearsal inventories the Aspire dependency
  graph separately.
- **.NET shared frameworks and OCI base image:** the tool relies on the .NET 11
  and ASP.NET Core 11 shared frameworks supplied by the host/SDK, and the OCI
  runtime stage starts from the pinned
  `mcr.microsoft.com/dotnet/aspnet:11.0.1@sha256:7307feb1b08419ff3d001b9f0280fbc090f5ec31f8de3caddac5b460e9e284a9`
  image. That base layer contains the .NET runtime, ASP.NET Core, Microsoft
  notices and OS packages that are not NuGet dependencies and are not
  enumerated by this file. Inspect and include the base image's notices and
  package licences for each architecture before publishing the OCI artifact.
- **Test, sample, tooling and CI dependencies:** these are not part of the
  published tool, Aspire package or OCI image, but are resolved by tests, samples
  or CI. Record them separately when reviewing a test image, test tool or source
  distribution:
  - Additional .NET projects and single-file `#:package` probes under `tests/`,
    `samples/` and [tools/TraceReference.cs](tools/TraceReference.cs) restore
    NuGet packages beyond the tool and Aspire graphs; projects pin direct
    references only, so record the restored transitive graph.
  - JavaScript smoke tests use the locked
    [tests/javascript/package-lock.json](tests/javascript/package-lock.json)
    (`@azure/service-bus` and transitive packages: mostly MIT, with
    BSD-3-Clause, ISC, 0BSD and Apache-2.0 components).
  - Python smoke tests install
    [tests/python/requirements.txt](tests/python/requirements.txt), which pins
    only `azure-servicebus`; transitive packages are resolved from PyPI at
    install time and must be recorded for each run.
  - Java SDK tests use [tests/java/pom.xml](tests/java/pom.xml) (Azure SDK and
    Netty native libraries plus test-scoped JUnit under EPL-2.0). There is no
    Maven dependency lock; use `mvn dependency:tree` to record resolved versions.
  - Go SDK tests use [tests/go/go.mod](tests/go/go.mod) and
    [tests/go/go.sum](tests/go/go.sum), pinning Azure SDK and Go modules under
    MIT, Apache-2.0, BSD and ISC licences.
  - The [Dockerfile](Dockerfile) build stage pins the .NET SDK image and the
    test-only [Functions image](tests/functions/Dockerfile) additionally pins a
    Microsoft Azure Functions .NET isolated runtime image and restores more NuGet
    packages. Their contents are build/test inputs, not the distributed image.
  - The [workflows](.github/workflows/) pin GitHub Actions by commit in
    [actions.lock](.github/workflows/actions.lock); these are CI inputs only.
  - Inputs for other checked-in content: the [lockfile](tools/json-editor/package-lock.json)
    records the JS build inputs (MIT); esbuild and its optional platform packages
    are used only to build the bundle and are not shipped in it. Apart from the
    generated `json-editor.js`, no vendored third-party source or binary is tracked
    in this repository.

## Gaps and review notes

- **OCI base image and host runtimes are not covered by the NuGet inventory.**
  This file records the 13 NuGet package dependencies and bundled web assets of
  the application layer. Base image OS packages, .NET runtime shared frameworks
  and architecture-specific notices must be reviewed from the pinned image
  digests before release; no complete base-image notice set is stored in this
  repository.
- **Packages without a shipped licence file:** `AMQPNetLite`,
  `Microsoft.Data.Sqlite(.Core)`, `Microsoft.AspNetCore.App.Internal.Assets` (MIT
  metadata only; it does ship `THIRD-PARTY-NOTICES.TXT`) and the four
  `SQLitePCLRaw.*` packages rely on verified upstream repository licence files.
  `dotnet/dotnet` has a repository-wide `THIRD-PARTY-NOTICES.txt` for the whole VMR,
  including build and test components; it is not shipped by these NuGet packages
  and is not reproduced here. The package-specific notice
  `Microsoft.AspNetCore.App.Internal.Assets` does ship is reproduced above.
- **Attribution scope:** `SQLite`'s package `LICENSE.txt` states public domain and
  points to `https://sqlite.org/copyright.html`; the package metadata separately
  names SourceGear, LLC for the native builds. The SQLite public-domain blessing is
  also present in the `SQLitePCLRaw` `NOTICE.TXT` above. No additional copyright
  ownership beyond the recorded package metadata and verified upstream files is
  asserted here.
- **Release gate:** this file documents sources and required texts but does not
  itself grant rights or constitute release-owner approval. Complete the
  [distribution review](docs/maintainers/release-runbook.md), including the base image/runtime terms,
  the separate Aspire dependency decision and per-architecture OCI review, and
  re-run the verification script whenever a dependency or bundle changes.

## Verification and regeneration

The generator is local/offline and fails closed if the restore graph, package
metadata or source-file hashes differ from the pinned manifest in the script.
First restore the tool project to obtain `project.assets.json`, then check or
rewrite this file:

```sh
dotnet restore src/ServiceBusLite/ServiceBusLite.csproj
python3 tools/release/generate_notices.py \\
  --assets src/ServiceBusLite/obj/project.assets.json \\
  --packages "${{NUGET_PACKAGES:-$HOME/.nuget/packages}}" --check
# Add --write instead of --check to regenerate THIRD-PARTY-NOTICES.md.
```

For each new dependency version or bundle rebuild, update the pinned package
manifest, verify the license/notice source files and hashes, update the embedded
upstream text only when its verified source changes, then run the generator and
review the diff. Dependency advisory status and resolved versions can change
without this file changing, so recheck them for each candidate.
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--assets",
        type=Path,
        required=True,
        help="Path to src/ServiceBusLite restore project.assets.json",
    )
    parser.add_argument(
        "--packages",
        type=Path,
        default=Path.home() / ".nuget" / "packages",
        help="NuGet global packages folder (default: ~/.nuget/packages)",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true", help="Fail if the checked-in file differs")
    action.add_argument("--write", action="store_true", help="Rewrite THIRD-PARTY-NOTICES.md")
    args = parser.parse_args()

    assets = args.assets.resolve()
    packages = args.packages.resolve()
    if not assets.is_file():
        raise SystemExit(f"Missing restore assets file: {assets}")
    verify_assets(assets, packages)
    verify_packages(packages)
    rendered = render(packages)
    if args.write:
        NOTICES_PATH.write_text(rendered, encoding="utf-8", newline="\n")
        print(f"Wrote {NOTICES_PATH.relative_to(ROOT)}")
        return 0
    current = NOTICES_PATH.read_text(encoding="utf-8")
    if current != rendered:
        import difflib

        diff = difflib.unified_diff(
            current.splitlines(),
            rendered.splitlines(),
            fromfile=str(NOTICES_PATH.name),
            tofile=f"{NOTICES_PATH.name} (rendered)",
            lineterm="",
        )
        print("\n".join(islice(diff, 200)))
        print("THIRD-PARTY-NOTICES.md is out of date; rerun with --write.", file=sys.stderr)
        return 1
    print(
        "Verified 13 bundled NuGet dependencies, source hashes and "
        "THIRD-PARTY-NOTICES.md."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
