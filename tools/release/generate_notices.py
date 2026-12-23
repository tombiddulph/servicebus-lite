#!/usr/bin/env python3
"""Verify and render bundled third-party notices for Service Bus Lite.

This script is intentionally local and deterministic. It checks the
ServiceBusLite.Native Native AOT restore graph and local NuGet package cache
against a pinned manifest, extracts the licence/notice files shipped by those
packages, and renders THIRD-PARTY-NOTICES.md. It does not contact the network
or publish anything.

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

# Supported Native AOT target platforms. The restore graph contains exactly one
# target RID pack set for the platform being built; the rendered notices use a
# <rid> placeholder so linux-x64 and linux-arm64 check the same checked-in file.
SUPPORTED_RIDS = ("linux-x64", "linux-arm64")

# Upstream licence/notice files used where the NuGet package itself does not ship
# a licence file. These were retrieved from the exact tags/commits below and
# verified by SHA-256. The Apache-2.0 and MIT texts are reproduced below from the
# verified sources; SQLitePCLRaw's NOTICE.TXT is included verbatim because it is
# an upstream attribution notice.
UPSTREAM_AZURE_AMQP_LICENSE = {
    "url": "https://raw.githubusercontent.com/Azure/azure-amqp/v2.7.5/LICENSE.txt",
    "sha256": "ab8d9fbca9b97a384ac0bac918d5f33aa1b4c439f80745f723c072730b2b23e5",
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
DOTNET_COMMIT = "d203efbcc95e6e682202de9bfe890a1bfd20a3f9"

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

# Verified verbatim from UPSTREAM_AZURE_AMQP_LICENSE["url"].
AZURE_AMQP_LICENSE_TEXT = "\n".join(
    [
        "Microsoft Azure/azure-amqp",
        "Copyright (c) Microsoft Corporation",
        "All rights reserved. ",
        "MIT License",
        "",
        "Permission is hereby granted, free of charge, to any person obtaining a copy ",
        'of this software and associated documentation files (the ""Software""), to deal',
        "in the Software without restriction, including without limitation the rights",
        "to use, copy, modify, merge, publish, distribute, sublicense, and/or sell ",
        "copies of the Software, and to permit persons to whom the Software is ",
        "furnished to do so, subject to the following conditions:",
        "",
        "The above copyright notice and this permission notice shall be included in ",
        "all copies or substantial portions of the Software.",
        "",
        "THE SOFTWARE IS PROVIDED *AS IS*, WITHOUT WARRANTY OF ANY KIND, EXPRESS OR ",
        "IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, ",
        "FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE ",
        "AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER ",
        "LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,",
        "OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN ",
        "THE SOFTWARE.",
    ]
) + "\n"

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

# Exact ServiceBusLite.Native target dependency graph for this candidate. Update
# this manifest, the upstream source provenance and the checked-in notices
# whenever a dependency changes, and review any new licence and attribution
# requirements.
PACKAGES = {
    "Microsoft.Azure.Amqp": {
        "version": "2.7.5",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Runtime AMQP 1.0 protocol implementation (`Microsoft.Azure.Amqp.dll`); AOT-compiled into the native broker and managed in the tool package.",
        "source": "Upstream repository tag `v2.7.5` `LICENSE.txt` (no package licence file).",
    },
    "Microsoft.Data.Sqlite": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Runtime meta-package (`lib/net10.0/_._`); brings `Microsoft.Data.Sqlite.Core` and the SQLitePCLRaw bundle.",
        "source": f"MIT text from `dotnet/dotnet` at `{DOTNET_COMMIT}` `LICENSE.TXT` (no package licence file).",
    },
    "Microsoft.Data.Sqlite.Core": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Runtime SQLite ADO.NET provider (`Microsoft.Data.Sqlite.dll`); AOT-compiled into the native broker and managed in the tool package.",
        "source": f"MIT text from `dotnet/dotnet` at `{DOTNET_COMMIT}` `LICENSE.TXT` (no package licence file).",
    },
    "Microsoft.DotNet.ILCompiler": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Build-time Native AOT compiler/ILC package; generates the self-contained native executable and is not copied into the tool package or `/app`.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (no package licence file).",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": "51fe2cc0347f36b3a22952fc7490e7ced90a557d5ce71344c1692f027285e66d"
        },
    },
    "Microsoft.NET.ILLink.Tasks": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Build-time trimming/ILLink task package; not copied into the tool package or `/app`.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (no package licence file).",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": "51fe2cc0347f36b3a22952fc7490e7ced90a557d5ce71344c1692f027285e66d"
        },
    },
    "OpenTelemetry": {
        "version": "1.22.0",
        "license": "Apache-2.0",
        "authors": "OpenTelemetry Authors",
        "copyright": "Copyright The OpenTelemetry Authors",
        "role": "Runtime `OpenTelemetry.dll`; AOT-compiled into the native broker and managed in the tool package.",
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
        "role": "Runtime `OpenTelemetry.Api.dll`; AOT-compiled into the native broker and managed in the tool package.",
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
        "role": "Runtime `OpenTelemetry.Api.ProviderBuilderExtensions.dll`; AOT-compiled into the native broker and managed in the tool package.",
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
        "role": "Runtime `OpenTelemetry.Exporter.OpenTelemetryProtocol.dll`; AOT-compiled into the native broker and managed in the tool package.",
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
        "role": "Native SQLite (`e_sqlite3`) runtime assets; the target RID's `libe_sqlite3.so` is copied to the native publish and `/app`, and `runtimes/` assets ship in the managed tool package.",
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
        "role": "Runtime `SQLitePCLRaw.core.dll`; AOT-compiled into the native broker and managed in the tool package.",
        "source": "Upstream `v3.0.5` commit `ed046114d5a30534e13294d94d78eb73de896ad4` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.provider.e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2025 SourceGear, LLC",
        "role": "Runtime `SQLitePCLRaw.provider.e_sqlite3.dll`; AOT-compiled into the native broker and managed in the tool package.",
        "source": "Upstream `v3.0.5` commit `ed046114d5a30534e13294d94d78eb73de896ad4` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
}

# Target-RID packages restored by the Native AOT publish graph. Names use a
# {rid} placeholder so the verified manifest and rendered notices are identical
# on linux-x64 and linux-arm64.
RID_PACKAGES = {
    "Microsoft.AspNetCore.App.Runtime.{rid}": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Target-RID ASP.NET Core runtime pack restored for the framework reference (`<rid>` is `linux-x64` or `linux-arm64`); a runtime/build input, not copied into the native `/app` layer or tool package.",
        "source": "Package `LICENSE.txt` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files": {
            "LICENSE.txt": "cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310",
            "THIRD-PARTY-NOTICES.TXT": "fe970484b338399def0b81b24d8a6005122d5c9f559a257c2ad22cbb83644cab",
        },
    },
    "Microsoft.NETCore.App.Runtime.{rid}": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Target-RID .NET runtime pack restored for the framework reference; a runtime/build input, not copied into the native `/app` layer or tool package.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files": {
            "LICENSE.TXT": "cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310",
            "THIRD-PARTY-NOTICES.TXT": "63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179",
        },
    },
    "Microsoft.NETCore.App.Runtime.NativeAOT.{rid}": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Target-RID Native AOT runtime pack (`libRuntime.WorkstationGC`, bootstrapper and native runtime objects); linked into the self-contained native executable and not copied as a package into `/app` or the tool package.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files": {
            "LICENSE.TXT": "cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310",
            "THIRD-PARTY-NOTICES.TXT": "63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179",
        },
    },
    "runtime.{rid}.Microsoft.DotNet.ILCompiler": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "role": "Target-RID Native AOT compiler pack (`tools/ilc` and runtime libraries); used only to publish the self-contained native executable and not copied into `/app` or the tool package.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (no package licence file).",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": "63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179"
        },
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


def package_rid(package_id: str) -> str | None:
    patterns = (
        r"^runtime\.(?P<rid>.+)\.Microsoft\.DotNet\.ILCompiler$",
        r"^Microsoft\.AspNetCore\.App\.Runtime\.(?P<rid>.+)$",
        r"^Microsoft\.NETCore\.App\.Runtime\.NativeAOT\.(?P<rid>.+)$",
        r"^Microsoft\.NETCore\.App\.Runtime\.(?P<rid>.+)$",
    )
    for pattern in patterns:
        match = re.fullmatch(pattern, package_id)
        if match:
            return match.group("rid")
    return None


def dependency_version(value: object, package_id: str) -> str:
    if not isinstance(value, str):
        raise SystemExit(f"Invalid download dependency version for {package_id}: {value!r}")
    match = re.search(r"[0-9]+(?:\.[0-9A-Za-z-]+)+(?:-[0-9A-Za-z.-]+)?", value)
    if not match:
        raise SystemExit(f"Invalid download dependency version for {package_id}: {value!r}")
    return match.group(0)


def resolve_restore_graph(assets_path: Path) -> tuple[dict[str, str], set[str]]:
    import json

    data = json.loads(assets_path.read_text(encoding="utf-8"))
    restored: dict[str, str] = {}
    for name, library in data.get("libraries", {}).items():
        if library.get("type") != "package":
            continue
        if "/" not in name:
            raise SystemExit(f"Invalid library name in restore graph: {name}")
        package_id, version = name.split("/", 1)
        restored[package_id] = version

    for framework in data.get("project", {}).get("frameworks", {}).values():
        if not isinstance(framework, dict):
            continue
        for dependency in framework.get("downloadDependencies", []):
            if not isinstance(dependency, dict) or not dependency.get("name"):
                continue
            package_id = dependency["name"]
            version = dependency_version(dependency.get("version"), package_id)
            if package_id in restored and restored[package_id] != version:
                raise SystemExit(
                    f"Restore graph version mismatch for {package_id}: "
                    f"{restored[package_id]} != {version}"
                )
            restored[package_id] = version

    rids = {rid for package_id in restored if (rid := package_rid(package_id)) is not None}
    if not rids:
        raise SystemExit(
            "Restore graph has no Native AOT target RID packages; restore and pass "
            "src/ServiceBusLite.Native/obj/project.assets.json"
        )
    unsupported = sorted(rids - set(SUPPORTED_RIDS))
    if unsupported:
        raise SystemExit(
            f"Unsupported Native AOT restore RID(s) {unsupported}; supported RIDs are {list(SUPPORTED_RIDS)}"
        )
    return restored, rids


def expected_packages(rids: set[str]) -> dict[str, dict[str, object]]:
    expected: dict[str, dict[str, object]] = {
        name: dict(info) for name, info in PACKAGES.items()
    }
    for template, info in RID_PACKAGES.items():
        for rid in sorted(rids):
            expected[template.format(rid=rid)] = dict(info)
    return expected


def verify_assets(assets_path: Path, packages: Path) -> tuple[dict[str, dict[str, object]], set[str]]:
    import json

    data = json.loads(assets_path.read_text(encoding="utf-8"))
    restored, rids = resolve_restore_graph(assets_path)
    expected_versions = {name: info["version"] for name, info in expected_packages(rids).items()}
    if restored != expected_versions:
        missing = sorted(set(expected_versions) - set(restored))
        extra = sorted(set(restored) - set(expected_versions))
        wrong = sorted(
            f"{name} {restored[name]} != {expected_versions[name]}"
            for name in set(expected_versions) & set(restored)
            if expected_versions[name] != restored[name]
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
    return expected_packages(rids), rids


def verify_packages(packages: Path, expected: dict[str, dict[str, object]]) -> dict[str, dict[str, str]]:
    texts: dict[str, dict[str, str]] = {}
    for name, info in expected.items():
        package_dir = packages / name.lower() / str(info["version"])
        if not package_dir.is_dir():
            raise SystemExit(f"Missing local package directory: {package_dir}")
        metadata = read_nuspec(package_dir)
        if metadata["id"] != name or metadata["version"] != info["version"]:
            raise SystemExit(f"Nuspec identity mismatch in {package_dir}: {metadata}")
        if name == "SQLite":
            if metadata["licenseType"] != "file" or metadata["license"] != "LICENSE.txt":
                raise SystemExit(
                    f"Licence change for {name} {info['version']}: {metadata}"
                )
        elif metadata["licenseType"] != "expression" or metadata["license"] != info["license"]:
            raise SystemExit(
                f"Licence change for {name} {info['version']}: "
                f"{metadata['licenseType']}/{metadata['license']!r}"
            )
        for field in ("authors", "copyright"):
            if metadata[field] != info[field]:
                raise SystemExit(
                    f"{field} change for {name} {info['version']}: "
                    f"{metadata[field]!r} != {info[field]!r}"
                )
        for filename, expected_hash in info.get("local_files", {}).items():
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


def render(packages: Path, rids: set[str]) -> str:
    if sha256_bytes(MIT_TEXT.encode("utf-8")) != UPSTREAM_DOTNET_LICENSE["sha256"]:
        raise SystemExit("Embedded MIT text no longer matches its verified upstream hash")
    if sha256_bytes(AZURE_AMQP_LICENSE_TEXT.encode("utf-8")) != UPSTREAM_AZURE_AMQP_LICENSE["sha256"]:
        raise SystemExit("Embedded Microsoft.Azure.Amqp licence text no longer matches its verified upstream hash")
    if sha256_bytes(SQLITEPCLRAW_NOTICE.encode("utf-8")) != UPSTREAM_SPL_NOTICE["sha256"]:
        raise SystemExit("Embedded SQLitePCLRaw notice no longer matches its verified upstream hash")

    rid = sorted(rids)[0]
    # Read shared texts from the local OpenTelemetry package and verify hashes.
    otel_license = packages / "opentelemetry" / "1.22.0" / "LICENSE.TXT"
    otel_notices = packages / "opentelemetry" / "1.22.0" / "THIRD-PARTY-NOTICES.TXT"
    apache_text = normalize(otel_license.read_text(encoding="utf-8"))
    otel_notice_text = normalize(otel_notices.read_text(encoding="utf-8"))

    sqlite_license = normalize(
        (packages / "sqlite" / "3.53.4" / "LICENSE.txt").read_text(encoding="utf-8")
    )
    dotnet_runtime_notice = normalize(
        (
            packages
            / "microsoft.dotnet.ilcompiler"
            / "11.0.1"
            / "THIRD-PARTY-NOTICES.TXT"
        ).read_text(encoding="utf-8")
    )
    aspnet_runtime_notice = normalize(
        (
            packages
            / f"microsoft.aspnetcore.app.runtime.{rid.lower()}"
            / "11.0.1"
            / "THIRD-PARTY-NOTICES.TXT"
        ).read_text(encoding="utf-8")
    )
    for name in (
        "microsoft.dotnet.ilcompiler",
        "microsoft.net.illink.tasks",
        f"runtime.{rid.lower()}.microsoft.dotnet.ilcompiler",
        f"microsoft.netcore.app.runtime.{rid.lower()}",
        f"microsoft.netcore.app.runtime.nativeaot.{rid.lower()}",
    ):
        other_notice = normalize(
            (packages / name / "11.0.1" / "THIRD-PARTY-NOTICES.TXT").read_text(encoding="utf-8")
        )
        if other_notice != dotnet_runtime_notice:
            raise SystemExit(f"Unexpected .NET runtime third-party notice mismatch in {name}")

    js_packages = editor_packages()

    render_packages: dict[str, dict[str, object]] = {
        name: info for name, info in PACKAGES.items()
    }
    render_packages.update(
        {template.replace("{rid}", "<rid>"): info for template, info in RID_PACKAGES.items()}
    )
    rows = []
    for name in sorted(render_packages, key=str.lower):
        info = render_packages[name]
        rows.append(
            f"| `{name}` | {info['version']} | {info['license']} | {info['role']} |"
        )
    package_table = "\n".join(rows)

    source_rows = [
        "| Package(s) | Package licence metadata / copyright | Verified licence and notice source(s) | SHA-256 of source file(s) |",
        "| --- | --- | --- | --- |",
        f"| `Microsoft.Azure.Amqp` 2.7.5 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Upstream tag `v2.7.5` [`LICENSE.txt`]({UPSTREAM_AZURE_AMQP_LICENSE['url']}) (no package licence file) | `{UPSTREAM_AZURE_AMQP_LICENSE['sha256']}` |",
        f"| `Microsoft.Data.Sqlite` / `Microsoft.Data.Sqlite.Core` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Upstream `dotnet/dotnet` [`LICENSE.TXT`]({UPSTREAM_DOTNET_LICENSE['url']}) at `{DOTNET_COMMIT}` (no package licence file) | `{UPSTREAM_DOTNET_LICENSE['sha256']}` |",
        f"| `Microsoft.DotNet.ILCompiler` / `Microsoft.NET.ILLink.Tasks` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `THIRD-PARTY-NOTICES.TXT` (identical CRLF source; same normalized text as the runtime packs) at repository commit `{DOTNET_COMMIT}` | `51fe2cc0347f36b3a22952fc7490e7ced90a557d5ce71344c1692f027285e66d` |",
        "| `Microsoft.AspNetCore.App.Runtime.<rid>` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `LICENSE.txt` and `THIRD-PARTY-NOTICES.TXT` | License `cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310`; notices `fe970484b338399def0b81b24d8a6005122d5c9f559a257c2ad22cbb83644cab` |",
        "| `Microsoft.NETCore.App.Runtime.<rid>` / `Microsoft.NETCore.App.Runtime.NativeAOT.<rid>` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` | License `cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310`; notices `63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179` |",
        "| `runtime.<rid>.Microsoft.DotNet.ILCompiler` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `THIRD-PARTY-NOTICES.TXT` (no package licence file) | `63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179` |",
        "| `OpenTelemetry` / `OpenTelemetry.Api` / `OpenTelemetry.Api.ProviderBuilderExtensions` / `OpenTelemetry.Exporter.OpenTelemetryProtocol` 1.22.0 | `Apache-2.0`; `Copyright The OpenTelemetry Authors` | Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (identical in all four packages) | License `1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6`; notices `3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3` |",
        "| `SQLite` 3.53.4 | File licence `LICENSE.txt` (`SQLite is Public Domain`); `Copyright 2014-2026 SourceGear, LLC` | Package `LICENSE.txt` | `99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95` |",
        f"| `SQLitePCLRaw.bundle_e_sqlite3` / `SQLitePCLRaw.config.e_sqlite3` / `SQLitePCLRaw.core` / `SQLitePCLRaw.provider.e_sqlite3` 3.0.5 | `Apache-2.0`; `Copyright 2014-2026 SourceGear, LLC` (bundle/config) or `Copyright 2014-2025 SourceGear, LLC` (core/provider) | Upstream `SQLitePCL.raw` [`LICENSE.TXT`]({UPSTREAM_SPL_LICENSE['url']}) and [`NOTICE.TXT`]({UPSTREAM_SPL_NOTICE['url']}); commit `ed046114d5a30534e13294d94d78eb73de896ad4` (`v3.0.5`) and commit `96043b8cff323f21919df86a431c136655d81b4a` (config) | License `{UPSTREAM_SPL_LICENSE['sha256']}`; notice `{UPSTREAM_SPL_NOTICE['sha256']}` |",
    ]
    source_table = "\n".join(source_rows)

    js_list = "\n".join(f"  - `{item}`" for item in js_packages)

    return f"""# Third-party notices

Service Bus Lite itself is licensed under the [Apache License, Version 2.0](LICENSE).
Third-party components retain their original copyright and licence terms.

This file contains the bundled redistribution notices for the Native AOT
headless broker (`ServiceBusLite.Native`), the same broker implementation
packaged as the managed `ServiceBusLite` .NET tool, and the self-contained
native payload (`ServiceBusLite.Native` and `libe_sqlite3.so`) copied into
`/app` for the OCI image. Explorer is a separate managed application under the
[native AOT ADR](docs/design/adr-native-aot.md); Razor, Blazor, SignalR and
Explorer assets are not bundled in the broker, tool package or OCI image. This
file is generated and checked by
[`tools/release/generate_notices.py`](tools/release/generate_notices.py) from the
local NuGet package cache and verified upstream licence files. It does not replace
the release-owner review or the [distribution review](docs/maintainers/release-runbook.md).

## What is bundled

The `ServiceBusLite.Native` project restores exactly these packages for
`net11.0`: 14 version-independent packages plus four target-RID packages for
the restored `linux-x64` or `linux-arm64` Native AOT publish (18 packages in
total). The AOT publish compiles the broker, `Microsoft.Azure.Amqp`, SQLitePCLRaw,
OpenTelemetry and project code into the self-contained native executable and
copies only `ServiceBusLite.Native` and `libe_sqlite3.so` into `/app`; it does not
ship managed `.dll`, `.deps.json` or `.runtimeconfig.json` files or web assets.
The `ServiceBusLite` tool package wraps the same broker implementation as
framework-dependent managed assemblies and carries the runtime package set; the
Native AOT compiler, linker and target-RID runtime packs are publish inputs and
are not copied as packages into the tool nupkg or `/app`. `<rid>` below means
the selected `linux-x64` or `linux-arm64` target. Direct project assemblies
(`ServiceBusLite*`) are project code under the repository's Apache-2.0 licence.

| Package | Version | Declared licence | Role in the native broker, tool or OCI application layer |
| --- | --- | --- | --- |
{package_table}

Meta-packages with no runtime asset in this target are listed because they are
part of the restored dependency graph and their licence metadata is part of the
inventory. The managed tool package does not include the Native AOT build-time
compiler, linker or runtime-pack packages.

### Verified sources and hashes

Hashes are SHA-256 of the exact source bytes. Where a package did not contain a
licence file, the listed upstream repository file at the exact tag/commit was
used; no copyright or licence text was inferred from package names alone.

{source_table}

## Required licence texts and notices

### Apache License 2.0

Applies to the four `SQLitePCLRaw.*` packages and the four `OpenTelemetry*`
packages. The complete Apache-2.0 terms reproduced below are the exact
`LICENSE.TXT` shipped in the OpenTelemetry packages
(`1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6`). The verified
upstream `SQLitePCLRaw` `LICENSE.TXT` has the same terms and
`cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30`.

{fence(apache_text)}
### Microsoft.Azure.Amqp MIT License

`Microsoft.Azure.Amqp` 2.7.5 declares `MIT` in its package metadata and ships no
licence file. The verified upstream tag `v2.7.5` `LICENSE.txt`
(`{UPSTREAM_AZURE_AMQP_LICENSE['sha256']}`) is reproduced in full:

{fence(AZURE_AMQP_LICENSE_TEXT)}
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

Applies to `Microsoft.Data.Sqlite`, `Microsoft.Data.Sqlite.Core`,
`Microsoft.DotNet.ILCompiler`, `Microsoft.NET.ILLink.Tasks`,
`Microsoft.AspNetCore.App.Runtime.<rid>`, `Microsoft.NETCore.App.Runtime.<rid>`,
`Microsoft.NETCore.App.Runtime.NativeAOT.<rid>` and
`runtime.<rid>.Microsoft.DotNet.ILCompiler` (all 11.0.1). Their package metadata
declares `MIT` and prints `© Microsoft Corporation. All rights reserved.`. The
full MIT permission text below is from the verified `dotnet/dotnet` repository
`LICENSE.TXT` at commit `{DOTNET_COMMIT}`
(`ae48df11a335dc1a615f4f938b69cba73bcf4485c4f97af49b38efb0f216353b`). The runtime
packs ship the same MIT text with a trailing newline
(`cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310`); the
ILCompiler, ILLink and `Microsoft.Azure.Amqp` packages ship no licence file.

{fence(MIT_TEXT)}
### .NET runtime and Native AOT third-party notices

`Microsoft.DotNet.ILCompiler`, `Microsoft.NET.ILLink.Tasks`,
`runtime.<rid>.Microsoft.DotNet.ILCompiler`, `Microsoft.NETCore.App.Runtime.<rid>`
and `Microsoft.NETCore.App.Runtime.NativeAOT.<rid>` ship the same
`THIRD-PARTY-NOTICES.TXT` after CRLF/LF normalisation. The raw source hashes are
`51fe2cc0347f36b3a22952fc7490e7ced90a557d5ce71344c1692f027285e66d` for the two
version-independent packages and
`63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179` for the
runtime packages. The notices cover the .NET runtime and Native AOT components
linked into the native executable and are reproduced in full.

{fence(dotnet_runtime_notice)}
### ASP.NET Core runtime pack third-party notices

`Microsoft.AspNetCore.App.Runtime.<rid>` 11.0.1 ships this separate
`THIRD-PARTY-NOTICES.TXT` (verified SHA-256
`fe970484b338399def0b81b24d8a6005122d5c9f559a257c2ad22cbb83644cab`). It is
reproduced in full.

{fence(aspnet_runtime_notice)}
### SQLite public-domain notice

`SQLite` 3.53.4 ships `LICENSE.txt` as its file-based licence (verified SHA-256
`99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95`). The package
metadata records `Copyright 2014-2026 SourceGear, LLC` for the native builds.

{fence(sqlite_license)}
## Not bundled in the broker, tool or OCI application layer

- **Explorer host and offline JavaScript editor bundle:** Per the
  [native AOT ADR](docs/design/adr-native-aot.md), `ServiceBusLite.Explorer.Host`
  is a separate managed Blazor application that talks to the headless broker
  over the private local management channel. It restores
  `Microsoft.AspNetCore.App.Internal.Assets` 11.0.1 and serves
  `src/ServiceBusLite.Explorer/wwwroot/json-editor.js` separately; neither is in
  the native broker executable, the `ServiceBusLite` tool package or `/app`.
  The checked-in editor bundle embeds the package name, version, copyright line
  and full MIT licence text for each of these {len(js_packages)} modules:

{js_list}

  Preserve that opening comment in source copies and in any separate Explorer
  distribution. The bundle is produced by
  [tools/json-editor/build.mjs](tools/json-editor/build.mjs), which fails the
  build if a contributing package is not MIT; the locked build inputs and
  rebuild steps are in [tools/json-editor/README.md](tools/json-editor/README.md).
  The MIT texts are kept inside the bundle itself and are not repeated here;
  include the Explorer dependency review when Explorer is distributed.
- **Embedded testing library:** `ServiceBusLite.Testing` contains the test host
  and the project's native broker, broker and management host assemblies; it
  does not bundle Explorer. The consuming project restores
  Azure.Messaging.ServiceBus and the other NuGet dependencies separately. Review
  the Testing dependency inventory for their licence terms.
- **Aspire hosting library:** `src/ServiceBusLite.Aspire.Hosting` is a separate
  dependency-only NuGet library. It declares `Aspire.Hosting` 17.0.2 and
  `YamlDotNet` 18.1.2 (plus transitive dependencies resolved by the consuming
  AppHost), but none of those packages are bundled in the `ServiceBusLite` .NET
  tool or the OCI image. Their licences and notices are not part of the bundled
  set above; review them separately for the Aspire package and each AppHost or
  consumer application. The private rehearsal inventories the Aspire dependency
  graph separately.
- **.NET shared frameworks and OCI base image:** the managed `ServiceBusLite`
  tool relies on the .NET 11 and ASP.NET Core 11 shared frameworks supplied by
  the host/SDK. The Native AOT broker is self-contained and does not require a
  shared .NET runtime, but the OCI runtime stage starts from the pinned
  `mcr.microsoft.com/dotnet/runtime-deps:11.0.1-resolute-chiseled-extra@sha256:5545562e7279a31b2545bbdd2024dcdd213ad0cd9325c797b84f4e8293f10bda`
  image. That base layer contains OS libraries (glibc, OpenSSL, zlib, ICU,
  time-zone data, CA certificates), Microsoft notices and OS packages that are
  not NuGet dependencies and are not enumerated by this file. Inspect and
  include the base image's notices and package licences for each architecture
  before publishing the OCI artifact.
- **Test, sample, tooling and CI dependencies:** these are not part of the
  published tool, Aspire package or OCI image, but are resolved by tests, samples
  or CI. Record them separately when reviewing a test image, test tool or source
  distribution:
  - Additional .NET projects and single-file `#:package` probes under `tests/`,
    `samples/` and [tools/TraceReference.cs](tools/TraceReference.cs) restore
    NuGet packages beyond the broker, tool and Aspire graphs; projects pin direct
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
    generated `json-editor.js` (used only by the separate Explorer host), no
    vendored third-party source or binary is tracked in this repository.

## Gaps and review notes

- **OCI base image and host runtimes are not covered by the NuGet inventory.**
  This file records the 18 NuGet package dependencies restored for the Native
  AOT broker and the managed tool runtime, plus the Explorer/tool separation.
  Base image OS packages, .NET runtime shared frameworks for the managed tool
  and architecture-specific notices must be reviewed from the pinned image
  digests before release; no complete base-image notice set is stored in this
  repository.
- **Packages without a shipped licence file:** `Microsoft.Azure.Amqp`,
  `Microsoft.Data.Sqlite(.Core)`, `Microsoft.DotNet.ILCompiler` and
  `Microsoft.NET.ILLink.Tasks` rely on verified upstream repository licence
  files. `runtime.<rid>.Microsoft.DotNet.ILCompiler` has package third-party
  notices but no licence file. The runtime packs ship `LICENSE.TXT`/`LICENSE.txt`
  and `THIRD-PARTY-NOTICES.TXT`. `dotnet/dotnet` has a repository-wide
  `THIRD-PARTY-NOTICES.txt` for the whole VMR, including build and test
  components; it is not shipped by these NuGet packages and is not reproduced
  here. The package-specific notices that are shipped are reproduced above.
- **Attribution scope:** `SQLite`'s package `LICENSE.txt` states public domain and
  points to `https://sqlite.org/copyright.html`; the package metadata separately
  names SourceGear, LLC for the native builds. The SQLite public-domain blessing is
  also present in the `SQLitePCLRaw` `NOTICE.TXT` above. No additional copyright
  ownership beyond the recorded package metadata and verified upstream files is
  asserted here.
- **Separate Explorer distribution:** Explorer assets, Blazor static web assets
  (`Microsoft.AspNetCore.App.Internal.Assets`) and the offline JSON editor
  bundle are excluded from the native broker/tool/OCI inventory above. If
  Explorer is published independently, create and record a separate dependency
  and notice review for that managed host and its assets.
- **Release gate:** this file documents sources and required texts but does not
  itself grant rights or constitute release-owner approval. Complete the
  [distribution review](docs/maintainers/release-runbook.md), including the base image/runtime terms,
  the separate Aspire and Explorer dependency decisions and per-architecture OCI review, and
  re-run the verification script whenever a dependency or bundle changes.

## Verification and regeneration

The generator is local/offline and fails closed if the restore graph, package
metadata or source-file hashes differ from the pinned manifest in the script.
First restore the native project to obtain the Native AOT `project.assets.json`,
then check or rewrite this file:

```sh
dotnet restore src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
python3 tools/release/generate_notices.py \\
  --assets src/ServiceBusLite.Native/obj/project.assets.json \\
  --packages "${{NUGET_PACKAGES:-$HOME/.nuget/packages}}" --check
# Add --write instead of --check to regenerate THIRD-PARTY-NOTICES.md.
```

On `linux-arm64`, pass the same project path; the generator accepts the
`linux-arm64` RID runtime packs and verifies the same checked-in notice file.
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
        help="Path to src/ServiceBusLite.Native restore project.assets.json",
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
    expected, rids = verify_assets(assets, packages)
    verify_packages(packages, expected)
    rendered = render(packages, rids)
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
        f"Verified {len(expected)} restored NuGet dependencies, source hashes and "
        "THIRD-PARTY-NOTICES.md."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
