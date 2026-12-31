#!/usr/bin/env python3
"""Verify and render bundled third-party notices for Service Bus Lite.

This script is intentionally local and deterministic. It checks the
ServiceBusLite.Native Native AOT restore graph (across linux-x64, linux-arm64,
osx-arm64, win-x64 and win-arm64), the portable ServiceBusLite.Explorer.Host
restore/publish graph, the optional ServiceBusLite.Mcp and ServiceBusLite tool
restore graphs, the offline Explorer JavaScript editor bundle and the local NuGet package cache
against a pinned manifest, extracts the licence and notice files shipped by
those packages, and renders THIRD-PARTY-NOTICES.md. It does not contact the
network or publish anything.

Usage:
  python3 tools/release/generate_notices.py --assets <project.assets.json> --check
  python3 tools/release/generate_notices.py --assets <project.assets.json> --rid <rid> --check
  python3 tools/release/generate_notices.py --explorer-assets <explorer/project.assets.json> --check
  python3 tools/release/generate_notices.py --mcp-assets <mcp/project.assets.json> --check
  python3 tools/release/generate_notices.py --tool-assets <tool/project.assets.json> --check
  python3 tools/release/generate_notices.py --assets <native/project.assets.json> \\
    --explorer-assets <explorer/project.assets.json> --mcp-assets <mcp/project.assets.json> \\
    --tool-assets <tool/project.assets.json> --write
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
from itertools import islice
import json
import os
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NOTICES_PATH = ROOT / "THIRD-PARTY-NOTICES.md"
EDITOR_BUNDLE = ROOT / "src" / "ServiceBusLite.Explorer" / "wwwroot" / "json-editor.js"
EDITOR_BUNDLE_SHA256 = "142699d2c5f6243060c91a03edb2c0ffbcc8d1678d21bd71c9302ac51b375adc"
EDITOR_LOCKFILE = ROOT / "tools" / "json-editor" / "package-lock.json"
EXPLORER_WWWROOT = ROOT / "src" / "ServiceBusLite.Explorer" / "wwwroot"
EXPLORER_CSPROJ = ROOT / "src" / "ServiceBusLite.Explorer.Host" / "ServiceBusLite.Explorer.Host.csproj"
LICENSE_SOURCE_DIR = ROOT / "tools" / "release" / "licenses"
MCP_LICENSE_SOURCE = LICENSE_SOURCE_DIR / "modelcontextprotocol-csharp-sdk-LICENSE.txt"
EXTENSIONS_LICENSE_SOURCE = LICENSE_SOURCE_DIR / "dotnet-extensions-LICENSE.txt"

NATIVE_PROJECT_NAME = "ServiceBusLite.Native"
NATIVE_PROJECT_LIBRARIES = frozenset({"ServiceBusLite.Broker", "ServiceBusLite.Management"})
EXPLORER_PROJECT_NAME = "ServiceBusLite.Explorer.Host"
EXPLORER_PROJECT_LIBRARIES = frozenset({"ServiceBusLite.Explorer", "ServiceBusLite.Management"})
MCP_PROJECT_NAME = "ServiceBusLite.Mcp"
MCP_PROJECT_LIBRARIES = frozenset({"ServiceBusLite.Management"})
EXPLORER_RUNTIME_PROJECTS = frozenset({EXPLORER_PROJECT_NAME, *EXPLORER_PROJECT_LIBRARIES})
EXPLORER_REQUIRED_TOP_FILES = (
    "ServiceBusLite.Explorer.Host.dll",
    "ServiceBusLite.Explorer.Host.runtimeconfig.json",
    "ServiceBusLite.Explorer.Host.deps.json",
    "ServiceBusLite.Explorer.dll",
    "ServiceBusLite.Management.dll",
)
EXPLORER_OPTIONAL_TOP_FILES = ("ServiceBusLite.Explorer.Host.staticwebassets.endpoints.json",)
EXPLORER_REQUIRED_WWWROOT_FILES = (
    "wwwroot/_framework/blazor.web.js",
    "wwwroot/_framework/blazor.server.js",
    "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js",
)
NOT_BUNDLED_HEADING = "## Not bundled in the broker, tool or OCI application layer"
MCP_PACKAGES_HEADING = "### Optional `ServiceBusLite.Mcp` tool package"

TOOL_PACKAGES_HEADING = "### Additional `ServiceBusLite` tool dependencies"
TOOL_PACKAGES = {
    "Wcwidth": {
        "version": "4.0.1",
        "license": "MIT",
        "authors": "Patrik Svensson and contributors",
        "copyright": "",
        "repository": {
            "type": "git",
            "url": "https://github.com/spectreconsole/wcwidth",
            "commit": "64a3f523d5dc27124e04ff9079137ac2c5c72143",
        },
        "source_file": "wcwidth-LICENSE.txt",
        "source_path": "LICENSE.md",
        "sha256": "29f03aba55e0761c5cb75a266839cd5cd25f013514fbe034bfb5a9b7529e8cce",
    },
    "XenoAtom.Ansi": {
        "version": "1.7.1",
        "license": "BSD-2-Clause",
        "authors": "Alexandre Mutel",
        "copyright": "Alexandre Mutel",
        "repository": {
            "type": "git",
            "url": "https://github.com/XenoAtom/XenoAtom.Ansi",
            "commit": "e42496fac5fbdc463caefe53ea0790af43621fa3",
        },
        "source_file": "xenoatom-ansi-LICENSE.txt",
        "source_path": "license.txt",
        "sha256": "b8c2fafe495dde03b26117cc2bc1bba8d85a3276709f0abf30919e0ea7b3892c",
    },
    "XenoAtom.Terminal": {
        "version": "2.7.0",
        "license": "BSD-2-Clause",
        "authors": "Alexandre Mutel",
        "copyright": "Alexandre Mutel",
        "repository": {
            "type": "git",
            "url": "https://github.com/XenoAtom/XenoAtom.Terminal",
            "commit": "3837bded149cfb11a2d54fcec1fda49e6617802b",
        },
        "source_file": "xenoatom-terminal-LICENSE.txt",
        "source_path": "license.txt",
        "sha256": "4bb78d0bf4e4d4e6e4156c8cc4a454eb444750b52ba91705daa7ea17c5cd61fd",
    },
    "XenoAtom.Terminal.UI": {
        "version": "3.13.0",
        "license": "BSD-2-Clause",
        "authors": "Alexandre Mutel",
        "copyright": "Alexandre Mutel",
        "repository": {
            "type": "git",
            "url": "https://github.com/XenoAtom/XenoAtom.Terminal.UI",
            "commit": "97e94999d8407cbb859b8ebd1f02e0d8d8efac09",
        },
        "source_file": "xenoatom-terminal-LICENSE.txt",
        "source_path": "license.txt",
        "sha256": "4bb78d0bf4e4d4e6e4156c8cc4a454eb444750b52ba91705daa7ea17c5cd61fd",
    },
}

# Supported Native AOT target platforms. The restore graph contains exactly one
# target RID pack set for the platform being built; the rendered notices use a
# <rid> placeholder so all five RIDs check the same checked-in file.
DESKTOP_RIDS = ("osx-arm64", "win-x64", "win-arm64")
SUPPORTED_RIDS = ("linux-x64", "linux-arm64") + DESKTOP_RIDS
UNIX_RIDS = ("linux-x64", "linux-arm64", "osx-arm64")
WINDOWS_RIDS = ("win-x64", "win-arm64")
SQLITE_NATIVE_ASSET_BY_RID = {
    "linux-x64": "libe_sqlite3.so",
    "linux-arm64": "libe_sqlite3.so",
    "osx-arm64": "libe_sqlite3.dylib",
    "win-x64": "e_sqlite3.dll",
    "win-arm64": "e_sqlite3.dll",
}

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
UPSTREAM_MCP_LICENSE = {
    "url": "https://raw.githubusercontent.com/modelcontextprotocol/csharp-sdk/2b7fd35fbe58dfb9f00eae8b3393e1a7361b5e01/LICENSE",
    "sha256": "7c6a686d2b34b86ad8c726e0ac4d76903b525f251d73e617f8db3879fa8f11fc",
}
UPSTREAM_EXTENSIONS_LICENSE = {
    "url": "https://raw.githubusercontent.com/dotnet/extensions/2a86d759c251eee39274c191bd9f8e14c58f875a/LICENSE",
    "sha256": "47f0ad8ba753eae5de6178291cd8f38bbb42d2368b177f8e11714ad17c701275",
}
DOTNET_COMMIT = "d203efbcc95e6e682202de9bfe890a1bfd20a3f9"
OTEL_COMMIT = "2563321301c8ddaed308a00add77ecfaaa341bf5"
SPL_CORE_COMMIT = "ed046114d5a30534e13294d94d78eb73de896ad4"
SPL_CONFIG_COMMIT = "96043b8cff323f21919df86a431c136655d81b4a"
MCP_COMMIT = "2b7fd35fbe58dfb9f00eae8b3393e1a7361b5e01"
EXTENSIONS_COMMIT = "2a86d759c251eee39274c191bd9f8e14c58f875a"

# Raw and LF-normalised SHA-256 digests of the .NET 11.0.1 package licence and
# third-party notice files. Unix RID packages ship LF files; Windows RID packages
# and version-independent compiler/static-asset packages ship CRLF files with the
# exact same normalised text.
RUNTIME_MIT_LF_SHA256 = "cfc21f5e8bd655ae997eec916138b707b1d290b83272c02a95c9f821b8c87310"
RUNTIME_MIT_CRLF_SHA256 = "d7a68596ab69b06f51ca278a6545148e4269a9381c26d597c13df5d88e08cf5b"
DOTNET_RUNTIME_NOTICE_LF_SHA256 = "63602f4e12a4521c80c921faf58bd2abaabb376a5895dfe87857d4547c1c1179"
DOTNET_RUNTIME_NOTICE_CRLF_SHA256 = "51fe2cc0347f36b3a22952fc7490e7ced90a557d5ce71344c1692f027285e66d"
ASPNET_RUNTIME_NOTICE_LF_SHA256 = "fe970484b338399def0b81b24d8a6005122d5c9f559a257c2ad22cbb83644cab"
ASPNET_RUNTIME_NOTICE_CRLF_SHA256 = "c7448ed684305802981ef06c3eb142eeac58a48ffc98e8789a010b75fa07f123"
ASPNET_RUNTIME_NOTICE_NORMALIZED_SHA256 = "529b1f40e11ff8be278e197e45fe75a7b71d22fb0b4cfaac978f96c4d5c1b5e9"

DOTNET_REPOSITORY = {
    "type": "git",
    "url": "https://github.com/dotnet/dotnet",
    "commit": DOTNET_COMMIT,
}
OTEL_REPOSITORY = {
    "type": "git",
    "url": "https://github.com/open-telemetry/opentelemetry-dotnet",
    "commit": OTEL_COMMIT,
}
MCP_REPOSITORY = {
    "type": "git",
    "url": "https://github.com/modelcontextprotocol/csharp-sdk",
    "commit": MCP_COMMIT,
}
EXTENSIONS_REPOSITORY = {
    "type": "git",
    "url": "https://github.com/dotnet/extensions",
    "commit": EXTENSIONS_COMMIT,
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
PACKAGES: dict[str, dict[str, object]] = {
    "Microsoft.Azure.Amqp": {
        "version": "2.7.5",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": {},
        "role": "Runtime AMQP 1.0 protocol implementation (`Microsoft.Azure.Amqp.dll`); AOT-compiled into the native broker and managed in the tool package.",
        "source": "Upstream repository tag `v2.7.5` `LICENSE.txt` (no package licence file).",
    },
    "Microsoft.Data.Sqlite": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Runtime meta-package (`lib/net10.0/_._`); brings `Microsoft.Data.Sqlite.Core` and the SQLitePCLRaw bundle.",
        "source": f"MIT text from `dotnet/dotnet` at `{DOTNET_COMMIT}` `LICENSE.TXT` (no package licence file).",
    },
    "Microsoft.Data.Sqlite.Core": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Runtime SQLite ADO.NET provider (`Microsoft.Data.Sqlite.dll`); AOT-compiled into the native broker and managed in the tool package.",
        "source": f"MIT text from `dotnet/dotnet` at `{DOTNET_COMMIT}` `LICENSE.TXT` (no package licence file).",
    },
    "Microsoft.DotNet.ILCompiler": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Build-time Native AOT compiler/ILC package; generates the self-contained native executable and is not copied into the native archive, tool package or `/app`.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (no package licence file).",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
        },
    },
    "Microsoft.NET.ILLink.Tasks": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Build-time trimming/ILLink task package; not copied into the native archive, tool package or `/app`.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (no package licence file).",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
        },
    },
    "OpenTelemetry": {
        "version": "1.22.0",
        "license": "Apache-2.0",
        "authors": "OpenTelemetry Authors",
        "copyright": "Copyright The OpenTelemetry Authors",
        "repository": OTEL_REPOSITORY,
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
        "repository": OTEL_REPOSITORY,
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
        "repository": OTEL_REPOSITORY,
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
        "repository": OTEL_REPOSITORY,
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
        "repository": {},
        "role": "Native SQLite (`e_sqlite3`) runtime assets; the target RID's `libe_sqlite3.so`, `libe_sqlite3.dylib` or `e_sqlite3.dll` is copied to the native publish and archive (`libe_sqlite3.so` in `/app`), and `runtimes/` assets ship in the managed tool package.",
        "source": "Package `LICENSE.txt` (`SQLite is Public Domain`); package nuspec declares the file licence and SourceGear copyright.",
        "local_files": {
            "LICENSE.txt": "99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95",
        },
    },
    "SQLitePCLRaw.bundle_e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2026 SourceGear, LLC",
        "repository": {
            "type": "git",
            "url": "https://github.com/ericsink/SQLitePCL.raw",
        },
        "role": "Runtime meta-package (no runtime assets in this target); brings `SQLite` and `SQLitePCLRaw.config.e_sqlite3`.",
        "source": "Upstream repository `v3.0.5` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.config.e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2026 SourceGear, LLC",
        "repository": {
            "type": "git",
            "url": "https://github.com/ericsink/SQLitePCL.raw",
            "commit": SPL_CONFIG_COMMIT,
        },
        "role": "Runtime `SQLitePCLRaw.batteries_v2.dll`; brings `SQLitePCLRaw.provider.e_sqlite3`.",
        "source": f"Upstream commit `{SPL_CONFIG_COMMIT}` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.core": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2025 SourceGear, LLC",
        "repository": {
            "type": "git",
            "url": "https://github.com/ericsink/SQLitePCL.raw",
            "commit": SPL_CORE_COMMIT,
        },
        "role": "Runtime `SQLitePCLRaw.core.dll`; AOT-compiled into the native broker and managed in the tool package.",
        "source": f"Upstream `v3.0.5` commit `{SPL_CORE_COMMIT}` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
    "SQLitePCLRaw.provider.e_sqlite3": {
        "version": "3.0.5",
        "license": "Apache-2.0",
        "authors": "Eric Sink",
        "copyright": "Copyright 2014-2025 SourceGear, LLC",
        "repository": {
            "type": "git",
            "url": "https://github.com/ericsink/SQLitePCL.raw",
            "commit": SPL_CORE_COMMIT,
        },
        "role": "Runtime `SQLitePCLRaw.provider.e_sqlite3.dll`; AOT-compiled into the native broker and managed in the tool package.",
        "source": f"Upstream `v3.0.5` commit `{SPL_CORE_COMMIT}` `LICENSE.TXT` and `NOTICE.TXT` (no package licence file).",
    },
}


def _rid_file_map(unix_files: dict[str, str], windows_files: dict[str, str]) -> dict[str, dict[str, str]]:
    mapping = {rid: dict(unix_files) for rid in UNIX_RIDS}
    mapping.update({rid: dict(windows_files) for rid in WINDOWS_RIDS})
    return mapping


# Target-RID packages restored by the Native AOT publish graph. Names use a
# {rid} placeholder so the verified manifest and rendered notices are identical
# across linux-x64, linux-arm64, osx-arm64, win-x64 and win-arm64, while each
# RID verifies its own exact LF (Unix) or CRLF (Windows) package files.
RID_PACKAGES: dict[str, dict[str, object]] = {
    "Microsoft.AspNetCore.App.Runtime.{rid}": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Target-RID ASP.NET Core runtime pack restored for the framework reference (`<rid>` is `linux-x64`, `linux-arm64`, `osx-arm64`, `win-x64` or `win-arm64`); a runtime/build input, not copied into the native archive, `/app` layer or tool package.",
        "source": "Package `LICENSE.txt` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files_by_rid": _rid_file_map(
            {
                "LICENSE.txt": RUNTIME_MIT_LF_SHA256,
                "THIRD-PARTY-NOTICES.TXT": ASPNET_RUNTIME_NOTICE_LF_SHA256,
            },
            {
                "LICENSE.txt": RUNTIME_MIT_CRLF_SHA256,
                "THIRD-PARTY-NOTICES.TXT": ASPNET_RUNTIME_NOTICE_CRLF_SHA256,
            },
        ),
    },
    "Microsoft.NETCore.App.Runtime.{rid}": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Target-RID .NET runtime pack restored for the framework reference; a runtime/build input, not copied into the native archive, `/app` layer or tool package.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files_by_rid": _rid_file_map(
            {
                "LICENSE.TXT": RUNTIME_MIT_LF_SHA256,
                "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_LF_SHA256,
            },
            {
                "LICENSE.TXT": RUNTIME_MIT_CRLF_SHA256,
                "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
            },
        ),
    },
    "Microsoft.NETCore.App.Runtime.NativeAOT.{rid}": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Target-RID Native AOT runtime pack (bootstrapper, GC and native runtime objects); linked into the self-contained native executable and not copied as a package into the native archive, `/app` or the tool package.",
        "source": "Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT`.",
        "local_files_by_rid": _rid_file_map(
            {
                "LICENSE.TXT": RUNTIME_MIT_LF_SHA256,
                "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_LF_SHA256,
            },
            {
                "LICENSE.TXT": RUNTIME_MIT_CRLF_SHA256,
                "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
            },
        ),
    },
    "runtime.{rid}.Microsoft.DotNet.ILCompiler": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Target-RID Native AOT compiler pack (`tools/ilc` and runtime libraries); used only to publish the self-contained native executable and not copied into the native archive, `/app` or the tool package.",
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (no package licence file).",
        "local_files_by_rid": _rid_file_map(
            {"THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_LF_SHA256},
            {"THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256},
        ),
    },
}

# Exact NuGet dependency graph restored by ServiceBusLite.Explorer.Host for the
# separate portable Explorer distribution (servicebus-lite-<version>-explorer.zip).
EXPLORER_PACKAGES: dict[str, dict[str, object]] = {
    "Microsoft.AspNetCore.App.Internal.Assets": {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": "Blazor static web assets (`wwwroot/_framework/blazor.web.js`, `blazor.server.js`, source maps and precompressed `.br`/`.gz` companions) packaged into `servicebus-lite-<version>-explorer.zip`.",
        "source": f"Upstream `dotnet/dotnet` `LICENSE.TXT` at `{DOTNET_COMMIT}` (no package licence file) and package `THIRD-PARTY-NOTICES.TXT`.",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": ASPNET_RUNTIME_NOTICE_CRLF_SHA256,
        },
        "normalized_files": {
            "THIRD-PARTY-NOTICES.TXT": ASPNET_RUNTIME_NOTICE_NORMALIZED_SHA256,
        },
    },
}

# Exact NuGet dependency graph restored by the optional ServiceBusLite.Mcp tool.
# It shares only ServiceBusLite.Management project code with the broker and
# never pulls broker, Native AOT, SQLite or Explorer payloads into its package.
MCP_PACKAGES: dict[str, dict[str, object]] = {
    "Microsoft.Extensions.AI.Abstractions": {
        "version": "10.5.2",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": EXTENSIONS_REPOSITORY,
        "role": "Transitive AI abstraction used by `ModelContextProtocol.Core` (`Microsoft.Extensions.AI.Abstractions.dll`); copied into the `ServiceBusLite.Mcp` tool package.",
        "source": f"Upstream `dotnet/extensions` `LICENSE` at `{EXTENSIONS_COMMIT}` (no package licence file).",
    },
    "ModelContextProtocol": {
        "version": "1.4.1",
        "license": "Apache-2.0",
        "authors": "ModelContextProtocol",
        "copyright": "© Model Context Protocol a Series of LF Projects, LLC.",
        "repository": MCP_REPOSITORY,
        "role": "MCP server SDK (`ModelContextProtocol.dll`); copied into the `ServiceBusLite.Mcp` tool package.",
        "source": f"Upstream `modelcontextprotocol/csharp-sdk` `LICENSE` at `{MCP_COMMIT}` (no package licence file; includes the project's Apache-2.0/MIT transition notice).",
    },
    "ModelContextProtocol.Core": {
        "version": "1.4.1",
        "license": "Apache-2.0",
        "authors": "ModelContextProtocol",
        "copyright": "© Model Context Protocol a Series of LF Projects, LLC.",
        "repository": MCP_REPOSITORY,
        "role": "MCP core protocol library (`ModelContextProtocol.Core.dll`); copied into the `ServiceBusLite.Mcp` tool package.",
        "source": f"Upstream `modelcontextprotocol/csharp-sdk` `LICENSE` at `{MCP_COMMIT}` (no package licence file; includes the project's Apache-2.0/MIT transition notice).",
    },
}

_MCP_EXTENSIONS_11_PACKAGES = (
    "Microsoft.Extensions.Configuration",
    "Microsoft.Extensions.Configuration.Binder",
    "Microsoft.Extensions.Configuration.CommandLine",
    "Microsoft.Extensions.Configuration.EnvironmentVariables",
    "Microsoft.Extensions.Configuration.FileExtensions",
    "Microsoft.Extensions.Configuration.Json",
    "Microsoft.Extensions.Configuration.UserSecrets",
    "Microsoft.Extensions.DependencyInjection",
    "Microsoft.Extensions.Diagnostics",
    "Microsoft.Extensions.FileProviders.Physical",
    "Microsoft.Extensions.FileSystemGlobbing",
    "Microsoft.Extensions.Hosting",
    "Microsoft.Extensions.Logging",
    "Microsoft.Extensions.Logging.Configuration",
    "Microsoft.Extensions.Logging.Console",
    "Microsoft.Extensions.Logging.Debug",
    "Microsoft.Extensions.Logging.EventLog",
    "Microsoft.Extensions.Logging.EventSource",
    "Microsoft.Extensions.Options.ConfigurationExtensions",
)
for _mcp_extension in _MCP_EXTENSIONS_11_PACKAGES:
    _extension_role = (
        "MCP host bootstrap library (`Microsoft.Extensions.Hosting.dll`); copied into the `ServiceBusLite.Mcp` tool package."
        if _mcp_extension == "Microsoft.Extensions.Hosting"
        else f"Transitive MCP host dependency (`{_mcp_extension}.dll`); copied into the `ServiceBusLite.Mcp` tool package."
    )
    MCP_PACKAGES[_mcp_extension] = {
        "version": "11.0.1",
        "license": "MIT",
        "authors": "Microsoft",
        "copyright": "© Microsoft Corporation. All rights reserved.",
        "repository": DOTNET_REPOSITORY,
        "role": _extension_role,
        "source": "Package `THIRD-PARTY-NOTICES.TXT` (same CRLF source and normalised text as the .NET runtime packs; no package licence file).",
        "local_files": {
            "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
        },
    }
MCP_PACKAGES["System.Diagnostics.EventLog"] = {
    "version": "11.0.1",
    "license": "MIT",
    "authors": "Microsoft",
    "copyright": "© Microsoft Corporation. All rights reserved.",
    "repository": DOTNET_REPOSITORY,
    "role": "Transitive Windows event-log logging dependency (`System.Diagnostics.EventLog.dll` and `runtimes/win` assets); copied into the `ServiceBusLite.Mcp` tool package.",
    "source": "Package `THIRD-PARTY-NOTICES.TXT` (same CRLF source and normalised text as the .NET runtime packs; no package licence file).",
    "local_files": {
        "THIRD-PARTY-NOTICES.TXT": DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
    },
}

# Exact offline CodeMirror/Lezer npm modules bundled into json-editor.js and
# locked in tools/json-editor/package-lock.json (build-only esbuild packages are
# verified to be MIT and excluded from the runtime bundle).
EDITOR_BUILD_ONLY_PACKAGES = frozenset({"esbuild"})
EDITOR_MODULES: dict[str, dict[str, str]] = {
    "@codemirror/commands": {
        "version": "6.11.2",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/lang-json": {
        "version": "6.0.2",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/language": {
        "version": "6.13.1",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/lint": {
        "version": "6.9.8",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/search": {
        "version": "6.7.3",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/state": {
        "version": "6.7.6",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/streamparser": {
        "version": "6.0.0",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@codemirror/view": {
        "version": "6.44.3",
        "license": "MIT",
        "copyright": "Copyright (C) 2018-2021 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@lezer/common": {
        "version": "1.5.7",
        "license": "MIT",
        "copyright": "Copyright (C) 2018 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@lezer/highlight": {
        "version": "1.2.5",
        "license": "MIT",
        "copyright": "Copyright (C) 2018 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@lezer/json": {
        "version": "1.0.3",
        "license": "MIT",
        "copyright": "Copyright (C) 2020 by Marijn Haverbeke <marijn@haverbeke.berlin>, Arun Srinivasan <rulfzid@gmail.com>, and others",
    },
    "@lezer/lr": {
        "version": "1.4.14",
        "license": "MIT",
        "copyright": "Copyright (C) 2018 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "@marijn/find-cluster-break": {
        "version": "1.0.4",
        "license": "MIT",
        "copyright": "Copyright (C) 2024 by Marijn Haverbeke <marijn@haverbeke.berlin>",
    },
    "crelt": {
        "version": "1.0.7",
        "license": "MIT",
        "copyright": "Copyright (C) 2020 by Marijn Haverbeke <marijn@haverbeke.berlin>",
    },
    "style-mod": {
        "version": "4.1.5",
        "license": "MIT",
        "copyright": "Copyright (C) 2018 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
    "w3c-keyname": {
        "version": "2.2.8",
        "license": "MIT",
        "copyright": "Copyright (C) 2016 by Marijn Haverbeke <marijn@haverbeke.berlin> and others",
    },
}


class NoticeError(Exception):
    """Raised when restored dependencies, package metadata or notices fail checks."""


def default_packages_path() -> Path:
    configured = os.environ.get("NUGET_PACKAGES", "").strip()
    if configured:
        return Path(configured)
    return Path.home() / ".nuget" / "packages"


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def normalize(text: str) -> str:
    return "\n".join(line.rstrip() for line in text.splitlines()).rstrip() + "\n"


def fence(text: str) -> str:
    if "```" in text or "~~~" in text:
        raise NoticeError("notice text contains an unsafe Markdown fence marker")
    return "```text\n" + normalize(text) + "```\n"


def _single_version(root: ET.Element, path: Path) -> str:
    versions = [
        (node.text or "").strip()
        for node in root.iter()
        if node.tag.rsplit("}", 1)[-1] == "Version" and (node.text or "").strip()
    ]
    if len(versions) != 1:
        raise NoticeError(f"Expected one Version in {path}, found {len(versions)}")
    return versions[0]


def read_csproj_version(csproj_path: Path) -> str:
    try:
        root = ET.parse(csproj_path).getroot()
    except (OSError, ET.ParseError) as error:
        raise NoticeError(f"Cannot read {csproj_path}: {error}") from error
    versions = [
        (node.text or "").strip()
        for node in root.iter()
        if node.tag.rsplit("}", 1)[-1] == "Version" and (node.text or "").strip()
    ]
    if len(versions) > 1:
        raise NoticeError(f"Expected one Version in {csproj_path}, found {len(versions)}")
    if len(versions) == 1:
        return versions[0]
    for parent in csproj_path.resolve().parents:
        props_path = parent / "Directory.Build.props"
        if props_path.is_file():
            try:
                props_root = ET.parse(props_path).getroot()
            except (OSError, ET.ParseError) as error:
                raise NoticeError(f"Cannot read {props_path}: {error}") from error
            return _single_version(props_root, props_path)
    raise NoticeError(
        f"No Version in {csproj_path} and no ancestor Directory.Build.props was found"
    )


def read_nuspec(package_dir: Path) -> dict[str, object]:
    nuspecs = sorted(package_dir.glob("*.nuspec"))
    if len(nuspecs) != 1:
        raise NoticeError(f"Expected one nuspec in {package_dir}, found {len(nuspecs)}")
    root = ET.parse(nuspecs[0]).getroot()
    ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
    metadata = root.find(f"{ns}metadata")
    if metadata is None:
        raise NoticeError(f"Nuspec has no metadata: {nuspecs[0]}")

    def child(name: str) -> str:
        element = metadata.find(f"{ns}{name}")
        return (element.text or "").strip() if element is not None else ""

    license_element = metadata.find(f"{ns}license")
    license_value = ""
    license_type = ""
    if license_element is not None:
        license_type = license_element.attrib.get("type", "")
        license_value = (license_element.text or "").strip()
    repo_element = metadata.find(f"{ns}repository")
    repository = (
        {
            key: repo_element.attrib[key]
            for key in ("type", "url", "commit")
            if key in repo_element.attrib
        }
        if repo_element is not None
        else {}
    )
    return {
        "id": child("id"),
        "version": child("version"),
        "authors": child("authors"),
        "copyright": child("copyright"),
        "licenseType": license_type,
        "license": license_value,
        "repository": repository,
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
        raise NoticeError(f"Invalid download dependency version for {package_id}: {value!r}")
    match = re.search(r"[0-9]+(?:\.[0-9A-Za-z-]+)+(?:-[0-9A-Za-z.-]+)?", value)
    if not match:
        raise NoticeError(f"Invalid download dependency version for {package_id}: {value!r}")
    return match.group(0)


def _read_restore_assets(
    assets_path: Path,
    *,
    expected_project_name: str | None = None,
    expected_project_libraries: frozenset[str] | None = None,
) -> tuple[dict, dict[str, str]]:
    try:
        data = json.loads(assets_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise NoticeError(f"Cannot read restore assets {assets_path}: {error}") from error
    if not isinstance(data, dict):
        raise NoticeError(f"Invalid restore assets structure in {assets_path}")

    restore_info = data.get("project", {}).get("restore", {})
    if not isinstance(restore_info, dict) or not restore_info.get("packagesPath"):
        raise NoticeError(f"Restore assets {assets_path} has no project.restore.packagesPath")
    if expected_project_name is not None:
        actual_project_name = restore_info.get("projectName")
        if actual_project_name != expected_project_name:
            raise NoticeError(
                f"Restore assets {assets_path} is for project {actual_project_name!r}, "
                f"expected {expected_project_name!r}"
            )

    restored: dict[str, str] = {}
    projects: set[str] = set()
    libraries = data.get("libraries")
    if not isinstance(libraries, dict):
        raise NoticeError(f"Restore assets {assets_path} has invalid libraries section")
    for name, library in libraries.items():
        if not isinstance(library, dict) or "/" not in name:
            raise NoticeError(f"Invalid library entry in restore graph: {name!r}")
        lib_id, version = name.split("/", 1)
        lib_type = library.get("type")
        if lib_type == "package":
            restored[lib_id] = version
        elif lib_type == "project":
            projects.add(lib_id)
        else:
            raise NoticeError(f"Unsupported library type {lib_type!r} for {name} in {assets_path}")

    if expected_project_libraries is not None and projects != set(expected_project_libraries):
        raise NoticeError(
            f"Project reference graph mismatch in {assets_path}: "
            f"found {sorted(projects)}, expected {sorted(expected_project_libraries)}"
        )

    for framework in data.get("project", {}).get("frameworks", {}).values():
        if not isinstance(framework, dict):
            continue
        for dependency in framework.get("downloadDependencies", []):
            if not isinstance(dependency, dict) or not dependency.get("name"):
                raise NoticeError(f"Malformed downloadDependency {dependency!r} in {assets_path}")
            package_id = dependency["name"]
            version = dependency_version(dependency.get("version"), package_id)
            if package_id in restored and restored[package_id] != version:
                raise NoticeError(
                    f"Restore graph version mismatch for {package_id}: "
                    f"{restored[package_id]} != {version}"
                )
            restored[package_id] = version

    return data, restored


def resolve_restore_graph(
    assets_path: Path, *, expected_rid: str | None = None
) -> tuple[dict[str, str], set[str]]:
    _data, restored = _read_restore_assets(
        assets_path,
        expected_project_name=NATIVE_PROJECT_NAME,
        expected_project_libraries=NATIVE_PROJECT_LIBRARIES,
    )
    rids = {rid for package_id in restored if (rid := package_rid(package_id)) is not None}
    if not rids:
        raise NoticeError(
            "Restore graph has no Native AOT target RID packages; restore and pass "
            "src/ServiceBusLite.Native/obj/project.assets.json"
        )
    unsupported = sorted(rids - set(SUPPORTED_RIDS))
    if unsupported:
        raise NoticeError(
            f"Unsupported Native AOT restore RID(s) {unsupported}; supported RIDs are {list(SUPPORTED_RIDS)}"
        )
    if len(rids) != 1:
        raise NoticeError(
            f"Expected exactly one Native AOT target RID in restore graph, found {sorted(rids)}"
        )
    if expected_rid is not None and rids != {expected_rid}:
        raise NoticeError(
            f"Restore graph target RID {sorted(rids)[0]!r} does not match --rid {expected_rid!r}"
        )
    return restored, rids


def expected_packages(rids: set[str]) -> dict[str, dict[str, object]]:
    expected: dict[str, dict[str, object]] = {
        name: dict(info) for name, info in PACKAGES.items()
    }
    for template, info in RID_PACKAGES.items():
        for rid in sorted(rids):
            entry = dict(info)
            by_rid = entry.pop("local_files_by_rid", None)
            if isinstance(by_rid, dict):
                if rid not in by_rid:
                    raise NoticeError(f"Missing pinned local file hashes for {template} on {rid}")
                entry["local_files"] = dict(by_rid[rid])
            expected[template.format(rid=rid)] = entry
    return expected


def _verify_restore_inventory(
    data: dict,
    restored: dict[str, str],
    expected: dict[str, dict[str, object]],
    packages: Path,
    label: str,
) -> None:
    expected_versions = {name: str(info["version"]) for name, info in expected.items()}
    if restored != expected_versions:
        missing = sorted(set(expected_versions) - set(restored))
        extra = sorted(set(restored) - set(expected_versions))
        wrong = sorted(
            f"{name} {restored[name]} != {expected_versions[name]}"
            for name in set(expected_versions) & set(restored)
            if expected_versions[name] != restored[name]
        )
        raise NoticeError(
            f"{label} restore graph does not match the pinned notice manifest: "
            f"missing={missing} extra={extra} version_mismatch={wrong}"
        )
    if packages.is_symlink() or not packages.is_dir():
        raise NoticeError(f"NuGet packages path is not a regular directory: {packages}")
    restore_packages = Path(data["project"]["restore"]["packagesPath"]).resolve()
    if restore_packages != packages.resolve():
        raise NoticeError(
            f"Assets packages path {restore_packages} does not match --packages {packages.resolve()}"
        )


def verify_assets(
    assets_path: Path, packages: Path, *, expected_rid: str | None = None
) -> tuple[dict[str, dict[str, object]], set[str]]:
    data, _ = _read_restore_assets(
        assets_path,
        expected_project_name=NATIVE_PROJECT_NAME,
        expected_project_libraries=NATIVE_PROJECT_LIBRARIES,
    )
    restored, rids = resolve_restore_graph(assets_path, expected_rid=expected_rid)
    expected = expected_packages(rids)
    _verify_restore_inventory(data, restored, expected, packages, "Native AOT")
    return expected, rids


def verify_packages(
    packages: Path,
    expected: dict[str, dict[str, object]],
    *,
    rids: set[str] | None = None,
) -> dict[str, dict[str, str]]:
    texts: dict[str, dict[str, str]] = {}
    for name, info in expected.items():
        package_dir = packages / name.lower() / str(info["version"])
        if package_dir.is_symlink() or not package_dir.is_dir():
            raise NoticeError(f"Missing local package directory: {package_dir}")
        metadata = read_nuspec(package_dir)
        if metadata["id"] != name or metadata["version"] != info["version"]:
            raise NoticeError(f"Nuspec identity mismatch in {package_dir}: {metadata}")
        if name == "SQLite":
            if metadata["licenseType"] != "file" or metadata["license"] != "LICENSE.txt":
                raise NoticeError(f"Licence change for {name} {info['version']}: {metadata}")
        elif metadata["licenseType"] != "expression" or metadata["license"] != info["license"]:
            raise NoticeError(
                f"Licence change for {name} {info['version']}: "
                f"{metadata['licenseType']}/{metadata['license']!r}"
            )
        for field in ("authors", "copyright"):
            if metadata[field] != info[field]:
                raise NoticeError(
                    f"{field} change for {name} {info['version']}: "
                    f"{metadata[field]!r} != {info[field]!r}"
                )
        if "repository" in info and metadata["repository"] != info["repository"]:
            raise NoticeError(
                f"repository metadata change for {name} {info['version']}: "
                f"{metadata['repository']!r} != {info['repository']!r}"
            )
        actual_names = {entry.name for entry in package_dir.iterdir()}
        local_files = info.get("local_files", {})
        assert isinstance(local_files, dict)
        normalized_files = info.get("normalized_files", {})
        assert isinstance(normalized_files, dict)
        for filename, expected_hash in local_files.items():
            path = package_dir / filename
            if filename not in actual_names or path.is_symlink() or not path.is_file():
                raise NoticeError(f"Missing expected package file: {path}")
            digest = sha256_file(path)
            if digest != expected_hash:
                raise NoticeError(f"Hash mismatch for {path}: {digest} != {expected_hash}")
            try:
                normalized = normalize(path.read_text(encoding="utf-8", errors="strict"))
            except UnicodeDecodeError as error:
                raise NoticeError(f"Invalid UTF-8 in {path}: {error}") from error
            expected_norm = normalized_files.get(filename)
            if expected_norm is not None:
                norm_digest = sha256_bytes(normalized.encode("utf-8"))
                if norm_digest != expected_norm:
                    raise NoticeError(
                        f"Normalized hash mismatch for {path}: {norm_digest} != {expected_norm}"
                    )
            texts.setdefault(name, {})[filename] = normalized

    if rids and "SQLite" in expected:
        sqlite_dir = packages / "sqlite" / str(expected["SQLite"]["version"])
        for rid in sorted(rids):
            sqlite_binary = SQLITE_NATIVE_ASSET_BY_RID[rid]
            native_asset = sqlite_dir / "runtimes" / rid / "native" / sqlite_binary
            if (
                native_asset.is_symlink()
                or not native_asset.is_file()
                or native_asset.stat().st_size <= 0
            ):
                raise NoticeError(
                    f"Missing target-RID native SQLite runtime asset for {rid}: {native_asset}"
                )
    return texts


def verify_editor_bundle(
    bundle_path: Path = EDITOR_BUNDLE,
    lockfile_path: Path = EDITOR_LOCKFILE,
) -> list[str]:
    if bundle_path.is_symlink() or not bundle_path.is_file():
        raise NoticeError(f"Missing offline editor bundle: {bundle_path}")
    raw = bundle_path.read_bytes()
    digest = sha256_bytes(raw)
    if digest != EDITOR_BUNDLE_SHA256:
        raise NoticeError(
            f"Offline editor bundle hash mismatch for {bundle_path}: "
            f"{digest} != {EDITOR_BUNDLE_SHA256}"
        )
    try:
        source = raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as error:
        raise NoticeError(f"Invalid UTF-8 in {bundle_path}: {error}") from error

    prefix = "/*! Generated by tools/json-editor. Third-party notices:\n"
    if not source.startswith(prefix) or "*/\n" not in source:
        raise NoticeError(f"Offline editor bundle {bundle_path} is missing its notice header")
    header, code = source.split("*/\n", 1)
    if not code.strip():
        raise NoticeError(f"Offline editor bundle {bundle_path} has no executable payload")
    header_body = header[len(prefix) :]
    pattern = re.compile(r"(?m)^(@?[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)?) (\d+\.\d+\.\d+)\n")
    matches = list(pattern.finditer(header_body))
    if not matches or matches[0].start() != 0:
        raise NoticeError(f"Malformed embedded JS package notices in {bundle_path}")

    parsed: list[tuple[str, str, str]] = []
    for index, match in enumerate(matches):
        name, version = match.group(1), match.group(2)
        start = match.end()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(header_body)
        parsed.append((name, version, header_body[start:end].strip()))

    expected_order = sorted(EDITOR_MODULES)
    actual_order = [name for name, _version, _body in parsed]
    if actual_order != expected_order:
        raise NoticeError(
            f"Embedded JS notice module list mismatch in {bundle_path}: "
            f"found {actual_order}, expected {expected_order}"
        )
    for name, version, body in parsed:
        spec = EDITOR_MODULES[name]
        if version != spec["version"]:
            raise NoticeError(
                f"Embedded JS notice version mismatch for {name}: {version} != {spec['version']}"
            )
        if spec["copyright"] not in body:
            raise NoticeError(f"Embedded JS notice for {name} is missing its copyright line")
        for clause in (
            "Permission is hereby granted, free of charge",
            "The above copyright notice and this permission notice shall be included",
            "THE SOFTWARE IS PROVIDED",
        ):
            if clause not in body:
                raise NoticeError(
                    f"Embedded JS notice for {name} is missing required MIT clause {clause!r}"
                )

    if lockfile_path.is_symlink() or not lockfile_path.is_file():
        raise NoticeError(f"Missing editor lockfile: {lockfile_path}")
    try:
        lock_data = json.loads(lockfile_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise NoticeError(f"Cannot read editor lockfile {lockfile_path}: {error}") from error
    lock_packages = lock_data.get("packages")
    if not isinstance(lock_packages, dict):
        raise NoticeError(f"Editor lockfile {lockfile_path} has no packages map")
    locked_runtime: dict[str, str] = {}
    for key, meta in lock_packages.items():
        if key == "":
            continue
        if not isinstance(key, str) or not key.startswith("node_modules/") or not isinstance(meta, dict):
            raise NoticeError(f"Unexpected lockfile entry {key!r} in {lockfile_path}")
        pkg_name = key[len("node_modules/") :]
        pkg_license = meta.get("license")
        if pkg_license != "MIT":
            raise NoticeError(
                f"Unreviewed non-MIT editor lockfile package {pkg_name} ({pkg_license!r})"
            )
        if pkg_name in EDITOR_BUILD_ONLY_PACKAGES or pkg_name.startswith("@esbuild/"):
            continue
        pkg_version = meta.get("version")
        if not isinstance(pkg_version, str):
            raise NoticeError(f"Missing version for {pkg_name} in {lockfile_path}")
        locked_runtime[pkg_name] = pkg_version

    expected_versions = {name: info["version"] for name, info in EDITOR_MODULES.items()}
    if locked_runtime != expected_versions:
        raise NoticeError(
            f"Editor lockfile runtime packages do not match embedded bundle notices: "
            f"lockfile={locked_runtime} expected={expected_versions}"
        )

    return [f"{name} {EDITOR_MODULES[name]['version']}" for name in expected_order]


def editor_packages() -> list[str]:
    return verify_editor_bundle()


def verify_explorer_assets(
    assets_path: Path, packages: Path
) -> tuple[dict[str, dict[str, object]], dict[str, dict[str, str]]]:
    data, restored = _read_restore_assets(
        assets_path,
        expected_project_name=EXPLORER_PROJECT_NAME,
        expected_project_libraries=EXPLORER_PROJECT_LIBRARIES,
    )
    rid_packages = [pkg for pkg in restored if package_rid(pkg) is not None]
    if rid_packages:
        raise NoticeError(
            f"Portable Explorer restore graph must remain RID-independent, found {sorted(rid_packages)}"
        )
    expected = {name: dict(info) for name, info in EXPLORER_PACKAGES.items()}
    _verify_restore_inventory(data, restored, expected, packages, "Portable Explorer")
    texts = verify_packages(packages, expected)
    return expected, texts


def verify_tool_sources() -> None:
    for name, info in TOOL_PACKAGES.items():
        source = LICENSE_SOURCE_DIR / info["source_file"]
        if source.is_symlink() or not source.is_file() or sha256_file(source) != info["sha256"]:
            raise NoticeError(f"Missing or changed licence source for {name}: {source}")


def render_tool_notice() -> str:
    tool_rows = "\n".join(
        f"| `{name}` | {info['version']} | {info['license']} | [Upstream licence](https://raw.githubusercontent.com/{info['repository']['url'].removeprefix('https://github.com/')}/{info['repository']['commit']}/{info['source_path']}) | `{info['sha256']}` |"
        for name, info in TOOL_PACKAGES.items()
    )
    tool_licenses = "\n".join(
        f"#### {label}\n\n{fence((LICENSE_SOURCE_DIR / filename).read_text(encoding='utf-8'))}"
        for label, filename in (
            ("Wcwidth MIT licence", "wcwidth-LICENSE.txt"),
            ("XenoAtom.Ansi BSD licence", "xenoatom-ansi-LICENSE.txt"),
            ("XenoAtom.Terminal and Terminal.UI BSD licence", "xenoatom-terminal-LICENSE.txt"),
        )
    )

    return f"""{TOOL_PACKAGES_HEADING}

The managed `ServiceBusLite` tool includes these four additional runtime packages.
They are not bundled in the native broker, Explorer or OCI application layer.
The licence texts below come from the repository commits listed in the NuGet packages.

| Package | Version | Declared licence | Source | SHA-256 |
| --- | --- | --- | --- | --- |
{tool_rows}

{tool_licenses}""".rstrip()


def verify_tool_assets(assets_path: Path, packages: Path) -> None:
    data, restored = _read_restore_assets(
        assets_path, expected_project_name="ServiceBusLite",
        expected_project_libraries=frozenset({"ServiceBusLite.Native", *NATIVE_PROJECT_LIBRARIES}),
    )
    expected = {name: dict(info) for name, info in PACKAGES.items()
                if name not in {"Microsoft.DotNet.ILCompiler", "Microsoft.NET.ILLink.Tasks"}}
    expected.update(TOOL_PACKAGES)
    _verify_restore_inventory(data, restored, expected, packages, "ServiceBusLite tool")
    verify_packages(packages, expected)
    verify_tool_sources()


def verify_mcp_assets(
    assets_path: Path, packages: Path
) -> tuple[dict[str, dict[str, object]], dict[str, dict[str, str]]]:
    data, restored = _read_restore_assets(
        assets_path,
        expected_project_name=MCP_PROJECT_NAME,
        expected_project_libraries=MCP_PROJECT_LIBRARIES,
    )
    rid_packages = [pkg for pkg in restored if package_rid(pkg) is not None]
    if rid_packages:
        raise NoticeError(
            f"Optional MCP tool restore graph must remain RID-independent, found {sorted(rid_packages)}"
        )
    expected = {name: dict(info) for name, info in MCP_PACKAGES.items()}
    _verify_restore_inventory(data, restored, expected, packages, "MCP tool")
    texts = verify_packages(packages, expected)
    return expected, texts


def verify_mcp_notices_document(notices_text: str) -> None:
    for source, upstream, label in (
        (MCP_LICENSE_SOURCE, UPSTREAM_MCP_LICENSE, "ModelContextProtocol"),
        (EXTENSIONS_LICENSE_SOURCE, UPSTREAM_EXTENSIONS_LICENSE, "dotnet/extensions"),
    ):
        if source.is_symlink() or not source.is_file():
            raise NoticeError(f"Missing verified upstream licence source: {source}")
        if sha256_file(source) != upstream["sha256"]:
            raise NoticeError(
                f"Verified upstream licence source hash mismatch for {source} ({label})"
            )
    if MCP_PACKAGES_HEADING not in notices_text:
        raise NoticeError(f"THIRD-PARTY-NOTICES.md is missing {MCP_PACKAGES_HEADING!r}")
    broker_section, mcp_section = notices_text.split(MCP_PACKAGES_HEADING, 1)
    for name in MCP_PACKAGES:
        if f"`{name}`" in broker_section:
            raise NoticeError(
                f"Optional MCP dependency {name} must not appear in the native broker notice table"
            )
    for name, info in MCP_PACKAGES.items():
        row = f"| `{name}` | {info['version']} |"
        if row not in mcp_section:
            raise NoticeError(
                f"THIRD-PARTY-NOTICES.md optional MCP section omits package row {row}"
            )
    required_markers = (
        UPSTREAM_MCP_LICENSE["sha256"],
        UPSTREAM_EXTENSIONS_LICENSE["sha256"],
        DOTNET_RUNTIME_NOTICE_CRLF_SHA256,
        "`servicebus-lite-mcp`",
        "`ServiceBusLite.Mcp.<version>.nupkg`",
    )
    for marker in required_markers:
        if marker not in mcp_section:
            raise NoticeError(
                f"THIRD-PARTY-NOTICES.md optional MCP section is missing {marker}"
            )
    if fence(MCP_LICENSE_SOURCE.read_text(encoding="utf-8")) not in mcp_section:
        raise NoticeError(
            "THIRD-PARTY-NOTICES.md is missing the verbatim ModelContextProtocol upstream licence text"
        )
    if fence(EXTENSIONS_LICENSE_SOURCE.read_text(encoding="utf-8")) not in mcp_section:
        raise NoticeError(
            "THIRD-PARTY-NOTICES.md is missing the verbatim dotnet/extensions MIT licence text"
        )


def verify_explorer_deps_data(deps: object, expected_version: str) -> None:
    if not isinstance(deps, dict):
        raise NoticeError("Explorer deps.json must contain a JSON object")
    libraries = deps.get("libraries")
    if not isinstance(libraries, dict):
        raise NoticeError("Explorer deps.json has no libraries object")
    expected_host_key = f"{EXPLORER_PROJECT_NAME}/{expected_version}"
    if expected_host_key not in libraries:
        raise NoticeError(
            f"Explorer version mismatch: expected {expected_host_key} in deps.json libraries"
        )
    seen_projects: set[str] = set()
    for key, meta in libraries.items():
        if not isinstance(key, str) or "/" not in key or not isinstance(meta, dict):
            raise NoticeError(f"Invalid Explorer deps.json library entry: {key!r}")
        lib_id, _lib_version = key.split("/", 1)
        lib_type = meta.get("type")
        if lib_type != "project" or lib_id not in EXPLORER_RUNTIME_PROJECTS:
            raise NoticeError(
                f"Unreviewed runtime dependency in Explorer deps.json: {key} (type={lib_type!r})"
            )
        if lib_id in seen_projects:
            raise NoticeError(f"Duplicate project entry in Explorer deps.json: {lib_id}")
        seen_projects.add(lib_id)
    if seen_projects != set(EXPLORER_RUNTIME_PROJECTS):
        raise NoticeError(
            f"Explorer deps.json project set mismatch: found {sorted(seen_projects)}, "
            f"expected {sorted(EXPLORER_RUNTIME_PROJECTS)}"
        )
    targets = deps.get("targets", {})
    if not isinstance(targets, dict):
        raise NoticeError("Explorer deps.json targets must be an object")
    for target_name, target_libs in targets.items():
        if not isinstance(target_libs, dict):
            raise NoticeError(f"Explorer deps.json target {target_name!r} is invalid")
        unexpected = sorted(set(target_libs) - set(libraries))
        if unexpected:
            raise NoticeError(
                f"Explorer deps.json target {target_name!r} lists undeclared libraries: {unexpected}"
            )


def verify_explorer_publish(
    publish_dir: Path,
    packages: Path,
    expected_version: str,
    *,
    repo: Path = ROOT,
) -> None:
    if publish_dir.is_symlink() or not publish_dir.is_dir():
        raise NoticeError(f"Explorer publish directory is missing or a symlink: {publish_dir}")

    by_rel: dict[str, Path] = {}
    for entry in sorted(publish_dir.rglob("*")):
        rel = entry.relative_to(publish_dir).as_posix()
        if entry.is_symlink():
            raise NoticeError(f"Explorer publish output contains symlink: {rel}")
        if entry.is_dir():
            continue
        if not entry.is_file() or entry.stat().st_size <= 0:
            raise NoticeError(f"Explorer publish output contains invalid or empty file: {rel}")
        by_rel[rel] = entry

    for required in (*EXPLORER_REQUIRED_TOP_FILES, *EXPLORER_REQUIRED_WWWROOT_FILES):
        if required not in by_rel:
            raise NoticeError(f"Explorer publish output missing required file: {required}")

    deps_path = by_rel["ServiceBusLite.Explorer.Host.deps.json"]
    try:
        deps = json.loads(deps_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise NoticeError(f"Cannot read {deps_path}: {error}") from error
    verify_explorer_deps_data(deps, expected_version)

    internal_assets_version = str(EXPLORER_PACKAGES["Microsoft.AspNetCore.App.Internal.Assets"]["version"])
    framework_source_dir = (
        packages
        / "microsoft.aspnetcore.app.internal.assets"
        / internal_assets_version
        / "staticwebassets"
        / "_framework"
    )
    if framework_source_dir.is_symlink() or not framework_source_dir.is_dir():
        raise NoticeError(
            f"Missing staticwebassets/_framework in restored Internal.Assets package: {framework_source_dir}"
        )
    explorer_wwwroot = repo / "src" / "ServiceBusLite.Explorer" / "wwwroot"
    if explorer_wwwroot.is_symlink() or not explorer_wwwroot.is_dir():
        raise NoticeError(f"Missing repository Explorer wwwroot: {explorer_wwwroot}")

    allowed_top = set(EXPLORER_REQUIRED_TOP_FILES) | set(EXPLORER_OPTIONAL_TOP_FILES)
    for rel, path in by_rel.items():
        if rel in allowed_top:
            continue
        if rel.endswith((".br", ".gz")):
            base_rel = rel.rsplit(".", 1)[0]
            if base_rel not in by_rel or not (
                base_rel.startswith("wwwroot/_framework/")
                or base_rel.startswith("wwwroot/_content/ServiceBusLite.Explorer/")
            ):
                raise NoticeError(f"Unexpected precompressed Explorer asset without verified source: {rel}")
            if rel.endswith(".gz"):
                try:
                    decompressed = gzip.decompress(path.read_bytes())
                except OSError as error:
                    raise NoticeError(f"Corrupt gzip Explorer asset {rel}: {error}") from error
                if decompressed != by_rel[base_rel].read_bytes():
                    raise NoticeError(f"Precompressed Explorer asset {rel} does not match {base_rel}")
            continue
        if rel.startswith("wwwroot/_framework/"):
            asset_name = rel[len("wwwroot/_framework/") :]
            if "/" in asset_name:
                raise NoticeError(f"Unexpected nested framework asset in Explorer output: {rel}")
            expected_source = framework_source_dir / asset_name
            if (
                expected_source.is_symlink()
                or not expected_source.is_file()
                or path.read_bytes() != expected_source.read_bytes()
            ):
                raise NoticeError(
                    f"Explorer framework asset {rel} does not match restored "
                    f"Microsoft.AspNetCore.App.Internal.Assets ({expected_source})"
                )
            continue
        if rel.startswith("wwwroot/_content/ServiceBusLite.Explorer/"):
            asset_name = rel[len("wwwroot/_content/ServiceBusLite.Explorer/") :]
            expected_source = explorer_wwwroot / asset_name
            if (
                expected_source.is_symlink()
                or not expected_source.is_file()
                or path.read_bytes() != expected_source.read_bytes()
            ):
                raise NoticeError(
                    f"Explorer static web asset {rel} does not match repository source {expected_source}"
                )
            continue
        raise NoticeError(f"Unexpected unreviewed file in Explorer publish output: {rel}")


def verify_explorer_notices_document(
    notices_text: str, aspnet_notice_normalized: str
) -> None:
    if NOT_BUNDLED_HEADING not in notices_text:
        raise NoticeError(f"THIRD-PARTY-NOTICES.md is missing {NOT_BUNDLED_HEADING!r}")
    bundled_section, explorer_and_other = notices_text.split(NOT_BUNDLED_HEADING, 1)
    for explorer_only in ("Microsoft.AspNetCore.App.Internal.Assets", "json-editor.js"):
        if explorer_only.lower() in bundled_section.lower():
            raise NoticeError(
                f"Explorer-only dependency {explorer_only} must not appear in the native broker section"
            )
    required_explorer_markers = (
        "`Microsoft.AspNetCore.App.Internal.Assets`",
        str(EXPLORER_PACKAGES["Microsoft.AspNetCore.App.Internal.Assets"]["version"]),
        ASPNET_RUNTIME_NOTICE_CRLF_SHA256,
        EDITOR_BUNDLE_SHA256,
        "servicebus-lite-<version>-explorer.zip",
    )
    for marker in required_explorer_markers:
        if marker not in explorer_and_other:
            raise NoticeError(
                f"THIRD-PARTY-NOTICES.md portable Explorer section is missing {marker}"
            )
    for module_name, spec in sorted(EDITOR_MODULES.items()):
        module_entry = f"`{module_name} {spec['version']}`"
        if module_entry not in explorer_and_other:
            raise NoticeError(
                f"THIRD-PARTY-NOTICES.md portable Explorer section omits JS module {module_entry}"
            )
    if fence(MIT_TEXT) not in notices_text:
        raise NoticeError("THIRD-PARTY-NOTICES.md is missing the verbatim MIT licence text")
    if fence(aspnet_notice_normalized) not in notices_text:
        raise NoticeError(
            "THIRD-PARTY-NOTICES.md is missing the verbatim ASP.NET Core third-party notices text"
        )
    verify_mcp_notices_document(notices_text)


def verify_explorer_distribution(
    explorer_assets: Path,
    packages: Path,
    publish_dir: Path | None = None,
    expected_version: str | None = None,
    *,
    repo: Path = ROOT,
    notices_path: Path | None = None,
) -> None:
    _expected, texts = verify_explorer_assets(explorer_assets, packages)
    verify_editor_bundle(
        bundle_path=repo / "src" / "ServiceBusLite.Explorer" / "wwwroot" / "json-editor.js",
        lockfile_path=repo / "tools" / "json-editor" / "package-lock.json",
    )
    if publish_dir is not None:
        version = expected_version or read_csproj_version(
            repo / "src" / "ServiceBusLite.Explorer.Host" / "ServiceBusLite.Explorer.Host.csproj"
        )
        verify_explorer_publish(publish_dir, packages, version, repo=repo)
    target_notices = notices_path if notices_path is not None else (repo / "THIRD-PARTY-NOTICES.md")
    if target_notices.is_symlink() or not target_notices.is_file():
        raise NoticeError(f"Missing THIRD-PARTY-NOTICES.md at {target_notices}")
    aspnet_notice = texts["Microsoft.AspNetCore.App.Internal.Assets"]["THIRD-PARTY-NOTICES.TXT"]
    verify_explorer_notices_document(target_notices.read_text(encoding="utf-8"), aspnet_notice)


def render(
    packages: Path,
    rids: set[str],
    *,
    explorer_texts: dict[str, dict[str, str]] | None = None,
) -> str:
    if sha256_bytes(MIT_TEXT.encode("utf-8")) != UPSTREAM_DOTNET_LICENSE["sha256"]:
        raise NoticeError("Embedded MIT text no longer matches its verified upstream hash")
    if sha256_bytes(AZURE_AMQP_LICENSE_TEXT.encode("utf-8")) != UPSTREAM_AZURE_AMQP_LICENSE["sha256"]:
        raise NoticeError("Embedded Microsoft.Azure.Amqp licence text no longer matches its verified upstream hash")
    if sha256_bytes(SQLITEPCLRAW_NOTICE.encode("utf-8")) != UPSTREAM_SPL_NOTICE["sha256"]:
        raise NoticeError("Embedded SQLitePCLRaw notice no longer matches its verified upstream hash")
    for source, upstream, label in (
        (MCP_LICENSE_SOURCE, UPSTREAM_MCP_LICENSE, "ModelContextProtocol"),
        (EXTENSIONS_LICENSE_SOURCE, UPSTREAM_EXTENSIONS_LICENSE, "dotnet/extensions"),
    ):
        if source.is_symlink() or not source.is_file():
            raise NoticeError(f"Missing verified upstream licence source: {source}")
        if sha256_file(source) != upstream["sha256"]:
            raise NoticeError(
                f"Verified upstream licence source hash mismatch for {source} ({label})"
            )
    verify_tool_sources()
    mcp_license_text = MCP_LICENSE_SOURCE.read_text(encoding="utf-8")
    extensions_mit_text = EXTENSIONS_LICENSE_SOURCE.read_text(encoding="utf-8")

    rid = sorted(rids)[0]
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
    if (
        sha256_bytes(aspnet_runtime_notice.encode("utf-8"))
        != ASPNET_RUNTIME_NOTICE_NORMALIZED_SHA256
    ):
        raise NoticeError(
            f"Unexpected ASP.NET Core runtime notice normalized hash for {rid}"
        )
    if explorer_texts is not None:
        internal_assets_notice = explorer_texts["Microsoft.AspNetCore.App.Internal.Assets"][
            "THIRD-PARTY-NOTICES.TXT"
        ]
        if internal_assets_notice != aspnet_runtime_notice:
            raise NoticeError(
                "Microsoft.AspNetCore.App.Internal.Assets THIRD-PARTY-NOTICES.TXT differs "
                "from Microsoft.AspNetCore.App.Runtime.<rid> after CRLF/LF normalisation"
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
            raise NoticeError(f"Unexpected .NET runtime third-party notice mismatch in {name}")
    for runtime_pkg, license_name in (
        (f"microsoft.aspnetcore.app.runtime.{rid.lower()}", "LICENSE.txt"),
        (f"microsoft.netcore.app.runtime.{rid.lower()}", "LICENSE.TXT"),
        (f"microsoft.netcore.app.runtime.nativeaot.{rid.lower()}", "LICENSE.TXT"),
    ):
        runtime_mit = normalize(
            (packages / runtime_pkg / "11.0.1" / license_name).read_text(encoding="utf-8")
        )
        if runtime_mit != normalize(MIT_TEXT):
            raise NoticeError(f"Unexpected MIT licence text mismatch in {runtime_pkg}")

    js_packages = verify_editor_bundle()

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

    mcp_rows = []
    for name in sorted(MCP_PACKAGES, key=str.lower):
        info = MCP_PACKAGES[name]
        mcp_rows.append(
            f"| `{name}` | {info['version']} | {info['license']} | {info['role']} |"
        )
    mcp_package_table = "\n".join(mcp_rows)

    mcp_source_rows = [
        "| Package(s) | Package licence metadata / copyright | Verified licence and notice source(s) | SHA-256 of source file(s) |",
        "| --- | --- | --- | --- |",
        f"| `ModelContextProtocol` / `ModelContextProtocol.Core` 1.4.1 | `Apache-2.0`; `© Model Context Protocol a Series of LF Projects, LLC.` | Upstream `modelcontextprotocol/csharp-sdk` [`LICENSE`]({UPSTREAM_MCP_LICENSE['url']}) at commit `{MCP_COMMIT}` (no package licence file; includes Apache-2.0/MIT transition terms) | `{UPSTREAM_MCP_LICENSE['sha256']}` |",
        f"| `Microsoft.Extensions.AI.Abstractions` 10.5.2 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Upstream `dotnet/extensions` [`LICENSE`]({UPSTREAM_EXTENSIONS_LICENSE['url']}) at commit `{EXTENSIONS_COMMIT}` (no package licence file) | `{UPSTREAM_EXTENSIONS_LICENSE['sha256']}` |",
        f"| `Microsoft.Extensions.*` 11.0.1 and `System.Diagnostics.EventLog` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `THIRD-PARTY-NOTICES.TXT` (identical CRLF source; same normalised text as the .NET runtime packs) at repository commit `{DOTNET_COMMIT}` | `{DOTNET_RUNTIME_NOTICE_CRLF_SHA256}` |",
    ]
    mcp_source_table = "\n".join(mcp_source_rows)

    source_rows = [
        "| Package(s) | Package licence metadata / copyright | Verified licence and notice source(s) | SHA-256 of source file(s) |",
        "| --- | --- | --- | --- |",
        f"| `Microsoft.Azure.Amqp` 2.7.5 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Upstream tag `v2.7.5` [`LICENSE.txt`]({UPSTREAM_AZURE_AMQP_LICENSE['url']}) (no package licence file) | `{UPSTREAM_AZURE_AMQP_LICENSE['sha256']}` |",
        f"| `Microsoft.Data.Sqlite` / `Microsoft.Data.Sqlite.Core` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Upstream `dotnet/dotnet` [`LICENSE.TXT`]({UPSTREAM_DOTNET_LICENSE['url']}) at `{DOTNET_COMMIT}` (no package licence file) | `{UPSTREAM_DOTNET_LICENSE['sha256']}` |",
        f"| `Microsoft.DotNet.ILCompiler` / `Microsoft.NET.ILLink.Tasks` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `THIRD-PARTY-NOTICES.TXT` (identical CRLF source; same normalized text as the runtime packs) at repository commit `{DOTNET_COMMIT}` | `{DOTNET_RUNTIME_NOTICE_CRLF_SHA256}` |",
        f"| `Microsoft.AspNetCore.App.Runtime.<rid>` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `LICENSE.txt` and `THIRD-PARTY-NOTICES.TXT` (LF on `linux-x64`, `linux-arm64`, `osx-arm64`; CRLF on `win-x64`, `win-arm64`; identical normalized text) | Unix license `{RUNTIME_MIT_LF_SHA256}`, notices `{ASPNET_RUNTIME_NOTICE_LF_SHA256}`; Windows license `{RUNTIME_MIT_CRLF_SHA256}`, notices `{ASPNET_RUNTIME_NOTICE_CRLF_SHA256}` |",
        f"| `Microsoft.NETCore.App.Runtime.<rid>` / `Microsoft.NETCore.App.Runtime.NativeAOT.<rid>` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (LF on `linux-x64`, `linux-arm64`, `osx-arm64`; CRLF on `win-x64`, `win-arm64`; identical normalized text) | Unix license `{RUNTIME_MIT_LF_SHA256}`, notices `{DOTNET_RUNTIME_NOTICE_LF_SHA256}`; Windows license `{RUNTIME_MIT_CRLF_SHA256}`, notices `{DOTNET_RUNTIME_NOTICE_CRLF_SHA256}` |",
        f"| `runtime.<rid>.Microsoft.DotNet.ILCompiler` 11.0.1 | `MIT`; `© Microsoft Corporation. All rights reserved.` | Package `THIRD-PARTY-NOTICES.TXT` (no package licence file; LF on `linux-x64`, `linux-arm64`, `osx-arm64`; CRLF on `win-x64`, `win-arm64`; identical normalized text) | Unix `{DOTNET_RUNTIME_NOTICE_LF_SHA256}`; Windows `{DOTNET_RUNTIME_NOTICE_CRLF_SHA256}` |",
        "| `OpenTelemetry` / `OpenTelemetry.Api` / `OpenTelemetry.Api.ProviderBuilderExtensions` / `OpenTelemetry.Exporter.OpenTelemetryProtocol` 1.22.0 | `Apache-2.0`; `Copyright The OpenTelemetry Authors` | Package `LICENSE.TXT` and `THIRD-PARTY-NOTICES.TXT` (identical in all four packages) | License `1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6`; notices `3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3` |",
        "| `SQLite` 3.53.4 | File licence `LICENSE.txt` (`SQLite is Public Domain`); `Copyright 2014-2026 SourceGear, LLC` | Package `LICENSE.txt` | `99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95` |",
        f"| `SQLitePCLRaw.bundle_e_sqlite3` / `SQLitePCLRaw.config.e_sqlite3` / `SQLitePCLRaw.core` / `SQLitePCLRaw.provider.e_sqlite3` 3.0.5 | `Apache-2.0`; `Copyright 2014-2026 SourceGear, LLC` (bundle/config) or `Copyright 2014-2025 SourceGear, LLC` (core/provider) | Upstream `SQLitePCL.raw` [`LICENSE.TXT`]({UPSTREAM_SPL_LICENSE['url']}) and [`NOTICE.TXT`]({UPSTREAM_SPL_NOTICE['url']}); commit `{SPL_CORE_COMMIT}` (`v3.0.5`) and commit `{SPL_CONFIG_COMMIT}` (config) | License `{UPSTREAM_SPL_LICENSE['sha256']}`; notice `{UPSTREAM_SPL_NOTICE['sha256']}` |",
    ]
    source_table = "\n".join(source_rows)

    js_list = "\n".join(
        f"    - `{name} {EDITOR_MODULES[name]['version']}` (`{EDITOR_MODULES[name]['license']}`; `{EDITOR_MODULES[name]['copyright']}`)"
        for name in sorted(EDITOR_MODULES)
    )
    explorer_pkg = EXPLORER_PACKAGES["Microsoft.AspNetCore.App.Internal.Assets"]

    rendered = f"""# Third-party notices

Service Bus Lite itself is licensed under the [Apache License, Version 2.0](LICENSE).
Third-party components retain their original copyright and licence terms.

This file contains the bundled redistribution notices for the Native AOT
headless broker (`ServiceBusLite.Native` on Linux and macOS, or
`ServiceBusLite.Native.exe` on Windows, distributed in
`servicebus-lite-<version>-<rid>.tar.gz` for `linux-x64`, `linux-arm64` and
`osx-arm64` and `servicebus-lite-<version>-<rid>.zip` for `win-x64` and
`win-arm64` alongside `libe_sqlite3.so`, `libe_sqlite3.dylib` or
`e_sqlite3.dll`), the same broker implementation packaged as the managed
`ServiceBusLite` .NET tool, the optional read-only MCP diagnostics tool
(`ServiceBusLite.Mcp` / `servicebus-lite-mcp`), and the self-contained Linux
native payload (`ServiceBusLite.Native` and `libe_sqlite3.so`) copied into `/app`
for the OCI image. Explorer (`ServiceBusLite.Explorer.Host`) is a separate
portable managed application under the [native AOT ADR](docs/design/adr-native-aot.md);
Razor, Blazor, SignalR and Explorer assets are never bundled in the native
broker archives, `.NET` tool packages or OCI image, and the separate portable
Explorer archive (`servicebus-lite-<version>-explorer.zip`) is inventoried in
the dedicated section below. This file is generated and checked by
[`tools/release/generate_notices.py`](tools/release/generate_notices.py) from the
local NuGet package cache and verified upstream licence files. It does not replace
the release-owner review or the [distribution review](docs/maintainers/release-runbook.md).

## What is bundled

The `ServiceBusLite.Native` project restores exactly these packages for
`net11.0`: 14 version-independent packages plus four target-RID packages for
the restored `linux-x64`, `linux-arm64`, `osx-arm64`, `win-x64` or `win-arm64`
Native AOT publish (18 packages in total). The AOT publish compiles the broker,
`Microsoft.Azure.Amqp`, SQLitePCLRaw, OpenTelemetry and project code into the
self-contained native executable (`ServiceBusLite.Native` or
`ServiceBusLite.Native.exe`), pairs it with the target RID's native SQLite
library (`libe_sqlite3.so`, `libe_sqlite3.dylib` or `e_sqlite3.dll`) in each
standalone platform archive, and copies only `ServiceBusLite.Native` and
`libe_sqlite3.so` (with `LICENSE` and `THIRD-PARTY-NOTICES.md`) into `/app` for
the Linux OCI image; it does not ship managed `.dll`, `.deps.json` or
`.runtimeconfig.json` files or web assets. The `ServiceBusLite` tool package
wraps the same broker implementation as framework-dependent managed assemblies
and carries the runtime package set; the Native AOT compiler, linker and
target-RID runtime packs are publish inputs and are not copied as packages into
the native archives, tool nupkg or `/app`. `<rid>` below means the selected
`linux-x64`, `linux-arm64`, `osx-arm64`, `win-x64` or `win-arm64` target. Direct
project assemblies (`ServiceBusLite*`) are project code under the repository's
Apache-2.0 licence.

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

{MCP_PACKAGES_HEADING}

`ServiceBusLite.Mcp` is packed separately as the `servicebus-lite-mcp` .NET tool
(`ServiceBusLite.Mcp.<version>.nupkg`). It restores exactly
{len(MCP_PACKAGES)} packages for `net11.0` and shares only the first-party
`ServiceBusLite.Management` library with the broker; no broker, Native AOT,
SQLite, AMQP or Explorer payload is copied into its package, and broker or
Explorer packages never include its MCP dependencies.

| Package | Version | Declared licence | Role in the `ServiceBusLite.Mcp` tool package |
| --- | --- | --- | --- |
{mcp_package_table}

#### Verified sources and hashes for the optional MCP tool

{mcp_source_table}

{render_tool_notice()}

## Required licence texts and notices

### Apache License 2.0

Applies to the four `SQLitePCLRaw.*` packages, the four `OpenTelemetry*`
packages and the two `ModelContextProtocol*` packages. The complete Apache-2.0
terms reproduced below are the exact `LICENSE.TXT` shipped in the OpenTelemetry
packages (`1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6`). The
verified upstream `SQLitePCLRaw` `LICENSE.TXT` has the same terms and
`cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30`. The
`ModelContextProtocol*` 1.4.1 packages declare Apache-2.0 in their package
metadata and ship no licence file; their verified upstream `LICENSE` additionally
records the project's MIT-to-Apache-2.0 transition terms and is reproduced in
full after the Azure Amqp notice.

{fence(apache_text)}
### ModelContextProtocol upstream LICENSE

`ModelContextProtocol` and `ModelContextProtocol.Core` 1.4.1 declare `Apache-2.0`
in package metadata and ship no licence file. The verified upstream
`modelcontextprotocol/csharp-sdk` `LICENSE` at commit `{MCP_COMMIT}`
(`{UPSTREAM_MCP_LICENSE['sha256']}`) includes the project's licensing-transition
terms for previously MIT-licensed contributions, documentation under CC-BY-4.0,
and the Apache-2.0 and MIT texts reproduced in full:

{fence(mcp_license_text)}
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
`Microsoft.NETCore.App.Runtime.NativeAOT.<rid>`,
`runtime.<rid>.Microsoft.DotNet.ILCompiler`, the 19 `Microsoft.Extensions.*`
11.0.1 packages in the optional MCP tool and `System.Diagnostics.EventLog` 11.0.1
(all 11.0.1). Their package metadata declares `MIT` and prints
`© Microsoft Corporation. All rights reserved.`. The full MIT permission text
below is from the verified `dotnet/dotnet` repository `LICENSE.TXT` at commit
`{DOTNET_COMMIT}` (`{UPSTREAM_DOTNET_LICENSE['sha256']}`). The Unix runtime packs
ship the same MIT text with LF line endings (`{RUNTIME_MIT_LF_SHA256}`) and the
Windows runtime packs ship the same MIT text with CRLF line endings
(`{RUNTIME_MIT_CRLF_SHA256}`); the ILCompiler, ILLink, `Microsoft.Azure.Amqp`
and 11.0.1 `Microsoft.Extensions.*`/`System.Diagnostics.EventLog` packages ship
no licence file. `Microsoft.Extensions.AI.Abstractions` 10.5.2 ships no licence
file either; its verified upstream `dotnet/extensions` MIT licence is reproduced
below.

{fence(MIT_TEXT)}
### Microsoft.Extensions.AI.Abstractions MIT License

`Microsoft.Extensions.AI.Abstractions` 10.5.2 is a transitive dependency of
`ModelContextProtocol.Core` 1.4.1 in the optional MCP tool package. Its package
metadata declares `MIT` and prints `© Microsoft Corporation. All rights reserved.`;
the verified upstream `dotnet/extensions` `LICENSE` at commit `{EXTENSIONS_COMMIT}`
(`{UPSTREAM_EXTENSIONS_LICENSE['sha256']}`) is reproduced in full:

{fence(extensions_mit_text)}
### .NET runtime and Native AOT third-party notices

`Microsoft.DotNet.ILCompiler`, `Microsoft.NET.ILLink.Tasks`,
`runtime.<rid>.Microsoft.DotNet.ILCompiler`, `Microsoft.NETCore.App.Runtime.<rid>`
and `Microsoft.NETCore.App.Runtime.NativeAOT.<rid>` ship the same
`THIRD-PARTY-NOTICES.TXT` after CRLF/LF normalisation; the 19
`Microsoft.Extensions.*` 11.0.1 packages and `System.Diagnostics.EventLog` 11.0.1
used by the optional MCP tool ship the same CRLF text (raw SHA-256
`{DOTNET_RUNTIME_NOTICE_CRLF_SHA256}`). The raw source hashes are
`{DOTNET_RUNTIME_NOTICE_CRLF_SHA256}` for the two version-independent packages and
the `win-x64` / `win-arm64` runtime and compiler packs (CRLF), and
`{DOTNET_RUNTIME_NOTICE_LF_SHA256}` for the `linux-x64`, `linux-arm64` and
`osx-arm64` runtime and compiler packs (LF). The notices cover the .NET runtime
and Native AOT components linked into the native executable and are reproduced in
full.

{fence(dotnet_runtime_notice)}
### ASP.NET Core runtime pack third-party notices

`Microsoft.AspNetCore.App.Runtime.<rid>` 11.0.1 ships this separate
`THIRD-PARTY-NOTICES.TXT` (verified SHA-256
`{ASPNET_RUNTIME_NOTICE_LF_SHA256}` with LF on `linux-x64`, `linux-arm64` and
`osx-arm64`, and `{ASPNET_RUNTIME_NOTICE_CRLF_SHA256}` with CRLF on `win-x64` and
`win-arm64`; identical normalized text). It is reproduced in full.

{fence(aspnet_runtime_notice)}
### SQLite public-domain notice

`SQLite` 3.53.4 ships `LICENSE.txt` as its file-based licence (verified SHA-256
`99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95`). The package
metadata records `Copyright 2014-2026 SourceGear, LLC` for the native builds.

{fence(sqlite_license)}
{NOT_BUNDLED_HEADING}

- **Separate portable Explorer distribution (`servicebus-lite-<version>-explorer.zip`):**
  Per the [native AOT ADR](docs/design/adr-native-aot.md),
  `ServiceBusLite.Explorer.Host` is a separate portable framework-dependent
  Blazor application that talks to the headless broker over the private local
  management channel. None of its packages or web assets are bundled in the five
  Native AOT broker archives, the `ServiceBusLite` or `ServiceBusLite.Mcp` .NET
  tool packages, `ServiceBusLite.Testing`, `ServiceBusLite.Aspire.Hosting`,
  `ServiceBusLite.Testcontainers` or
  `/app` in the OCI image, and `servicebus-lite-<version>-explorer.zip` contains
  no broker, AMQP, SQLite or OpenTelemetry assemblies. When distributed as
  `servicebus-lite-<version>-explorer.zip`, the archive ships `LICENSE`,
  `THIRD-PARTY-NOTICES.md`, `README.txt`, the first-party managed assemblies
  (`ServiceBusLite.Explorer.Host.dll`, `ServiceBusLite.Explorer.dll` and
  `ServiceBusLite.Management.dll` under Apache-2.0; zero third-party packages in
  `ServiceBusLite.Explorer.Host.deps.json`), first-party Explorer static assets
  under `wwwroot/_content/ServiceBusLite.Explorer/`, and exactly these verified
  third-party static web inputs:
  - **Restored NuGet dependency (`src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj`):**
    restores exactly one NuGet package for `net11.0` —
    `Microsoft.AspNetCore.App.Internal.Assets` {explorer_pkg['version']} (`{explorer_pkg['license']}`;
    `{explorer_pkg['copyright']}`; repository `https://github.com/dotnet/dotnet`
    at `{DOTNET_COMMIT}`). {explorer_pkg['role']} The package ships
    `THIRD-PARTY-NOTICES.TXT` (CRLF SHA-256 `{ASPNET_RUNTIME_NOTICE_CRLF_SHA256}`,
    identical after CRLF/LF normalisation to the
    [ASP.NET Core runtime pack third-party notices](#aspnet-core-runtime-pack-third-party-notices)
    reproduced in full above) and is covered by the verified `dotnet/dotnet`
    [MIT License](#mit-license) text (`{UPSTREAM_DOTNET_LICENSE['sha256']}`)
    reproduced above.
  - **Offline JavaScript editor bundle (`src/ServiceBusLite.Explorer/wwwroot/json-editor.js`):**
    copied to `wwwroot/_content/ServiceBusLite.Explorer/json-editor.js` (with
    `.br` and `.gz` precompressed companions; verified bundle SHA-256
    `{EDITOR_BUNDLE_SHA256}`). The checked-in bundle embeds the package name,
    version, copyright line and full MIT licence text for each of these
    {len(js_packages)} modules locked in
    [tools/json-editor/package-lock.json](tools/json-editor/package-lock.json):

{js_list}

    Preserve that opening comment in source copies and in
    `servicebus-lite-<version>-explorer.zip`. The bundle is produced by
    [tools/json-editor/build.mjs](tools/json-editor/build.mjs), which fails the
    build if a contributing package is not MIT; the locked build inputs and
    rebuild steps are in [tools/json-editor/README.md](tools/json-editor/README.md).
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
- **Testcontainers library:** `src/ServiceBusLite.Testcontainers` is a separate
  dependency-only NuGet library declaring `Testcontainers` 4.17.0; it is not
  bundled in the `ServiceBusLite` .NET tool or OCI image.
- **Optional MCP diagnostics tool package:** `ServiceBusLite.Mcp` is a separate
  .NET tool distribution (`ServiceBusLite.Mcp.<version>.nupkg` / command
  `servicebus-lite-mcp`) for local read-only diagnostics over MCP stdio. It is
  part of release candidate assembly and registry publication, but is not bundled
  into the broker tool, Explorer or OCI image; its own package ships `README.md`, `LICENSE`
  and this file plus the first-party `ServiceBusLite.Mcp` and
  `ServiceBusLite.Management` assemblies and exactly the {len(MCP_PACKAGES)}
  third-party packages above. The existing broker and Explorer package graphs
  do not include those MCP dependencies.
- **.NET shared frameworks and OCI base image:** the managed `ServiceBusLite`
  tool, the optional `ServiceBusLite.Mcp` tool and the portable
  `ServiceBusLite.Explorer.Host` archive rely on the .NET
  11 and ASP.NET Core 11 shared frameworks supplied by the host/SDK. The five
  Native AOT broker archives are self-contained and do not require a shared .NET
  runtime (relying only on host OS system libraries), while the Linux OCI runtime
  stage starts from the pinned
  `mcr.microsoft.com/dotnet/runtime-deps:11.0.1-resolute-chiseled@sha256:35afbb04b2c3bef1648e794eec329de7124c1bc492fcfd3e600dbd704e5e8f90`
  image. That base layer contains OS libraries (glibc, OpenSSL, zlib,
  CA certificates), Microsoft notices and OS packages that are
  not NuGet dependencies and are not enumerated by this file. Inspect and
  include the base image's notices and package licences for each architecture
  before publishing the OCI artifact.
- **Test, sample, tooling and CI dependencies:** these are not part of the
  published tool, Aspire package, Testing package, native archives, portable
  Explorer archive or OCI image, but are resolved by tests, samples or CI. Record
  them separately when reviewing a test image, test tool or source distribution:
  - Additional .NET projects and single-file `#:package` probes under `tests/`,
    `samples/` and [tools/TraceReference.cs](tools/TraceReference.cs) restore
    NuGet packages beyond the broker, tool, Explorer and Aspire graphs; projects
    pin direct references only, so record the restored transitive graph.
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
  This file records the 18 NuGet package dependencies restored for each of the
  five Native AOT broker RIDs (`linux-x64`, `linux-arm64`, `osx-arm64`,
  `win-x64`, `win-arm64`), the four additional managed `ServiceBusLite` tool
  dependencies, the
  {len(MCP_PACKAGES)} NuGet package dependencies restored by the optional
  `ServiceBusLite.Mcp` tool, plus the verified
  `Microsoft.AspNetCore.App.Internal.Assets` 11.0.1 and 16-module offline
  `json-editor.js` inventory for the separate portable Explorer archive
  (`servicebus-lite-<version>-explorer.zip`). Base image OS packages, host OS
  libraries for the desktop/Linux native binaries, .NET and ASP.NET Core 11
  shared frameworks for the managed tool and portable Explorer host, and
  architecture-specific image notices must be reviewed before release; no
  complete base-image notice set is stored in this repository.
- **Packages without a shipped licence file:** `Microsoft.Azure.Amqp`,
  `Microsoft.Data.Sqlite(.Core)`, `Microsoft.DotNet.ILCompiler`,
  `Microsoft.NET.ILLink.Tasks`, `Microsoft.AspNetCore.App.Internal.Assets`,
  `ModelContextProtocol(.Core)`, `Microsoft.Extensions.AI.Abstractions`,
  `Wcwidth`, `XenoAtom.Ansi`, `XenoAtom.Terminal`, `XenoAtom.Terminal.UI` and the
  11.0.1 `Microsoft.Extensions.*`/`System.Diagnostics.EventLog` packages rely on
  verified upstream repository licence files or shipped package third-party
  notices. `runtime.<rid>.Microsoft.DotNet.ILCompiler`,
  `Microsoft.AspNetCore.App.Internal.Assets` and the 11.0.1
  `Microsoft.Extensions.*`/`System.Diagnostics.EventLog` packages ship package
  third-party notices but no licence file. The runtime packs ship
  `LICENSE.TXT`/`LICENSE.txt` and
  `THIRD-PARTY-NOTICES.TXT` (LF on `linux-x64`, `linux-arm64` and `osx-arm64`;
  CRLF on `win-x64` and `win-arm64`). `dotnet/dotnet` has a repository-wide
  `THIRD-PARTY-NOTICES.txt` for the whole VMR, including build and test
  components; it is not shipped by these NuGet packages and is not reproduced
  here. The package-specific notices that are shipped are reproduced above.
- **Attribution scope:** `SQLite`'s package `LICENSE.txt` states public domain and
  points to `https://sqlite.org/copyright.html`; the package metadata separately
  names SourceGear, LLC for the native builds. The SQLite public-domain blessing is
  also present in the `SQLitePCLRaw` `NOTICE.TXT` above. No additional copyright
  ownership beyond the recorded package metadata and verified upstream files is
  asserted here.
- **Broker, Explorer and MCP distribution boundaries:** Explorer assets, Blazor
  static web assets (`Microsoft.AspNetCore.App.Internal.Assets`) and the offline
  JSON editor bundle (`json-editor.js`) are excluded from every native broker
  archive, NuGet package and OCI image, and are verified separately when packaging
  `servicebus-lite-<version>-explorer.zip`. The optional `ServiceBusLite.Mcp`
  package contains only its own first-party assemblies and the MCP dependencies
  listed above; it contains no broker, Native AOT, SQLite, AMQP or Explorer
  payload, and the existing broker and Explorer packages remain independent.
- **Release gate:** this file documents sources and required texts but does not
  itself grant rights or constitute release-owner approval. Complete the
  [distribution review](docs/maintainers/release-runbook.md), including the base image/runtime terms,
  the separate Aspire and Explorer dependency decisions and per-architecture OCI review, and
  re-run the verification script whenever a dependency or bundle changes.

## Verification and regeneration

The generator is local/offline and fails closed if the restore graph, package
metadata, embedded JS bundle notices or source-file hashes differ from the
pinned manifest in the script. Restore the native project (for any of
`linux-x64`, `linux-arm64`, `osx-arm64`, `win-x64` or `win-arm64`), the optional
MCP tool, managed tool and/or the portable Explorer host, then check or rewrite this file:

```sh
dotnet restore src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj
dotnet restore src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj
dotnet restore src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj
dotnet restore src/ServiceBusLite.Native/ServiceBusLite.Native.csproj -r linux-x64
python3 tools/release/generate_notices.py \\
  --assets src/ServiceBusLite.Native/obj/project.assets.json \\
  --mcp-assets src/ServiceBusLite.Mcp/obj/project.assets.json \\
  --tool-assets src/ServiceBusLite.Tool/obj/project.assets.json \\
  --explorer-assets src/ServiceBusLite.Explorer.Host/obj/project.assets.json \\
  --packages "${{NUGET_PACKAGES:-$HOME/.nuget/packages}}" --check
# Add --write instead of --check to regenerate THIRD-PARTY-NOTICES.md.
```

On `linux-arm64`, `osx-arm64`, `win-x64` or `win-arm64`, pass `--rid <rid>` and
the target RID's `project.assets.json`; the generator verifies that platform's
exact RID runtime/compiler packs and native SQLite asset against the same
checked-in notice file. Pass `--explorer-assets` (and optionally
`--explorer-publish <dir>`) to verify the portable Explorer dependency graph,
`deps.json` and static web assets independently or alongside `--assets`. Pass
`--tool-assets` to verify the managed tool restore graph and its package metadata. Use
`--mcp-assets` to verify the optional `ServiceBusLite.Mcp` restore graph and
pinned package metadata/hashes independently or alongside the other graphs. For
each new dependency version or bundle rebuild, update the pinned package
manifest, verify the license/notice source files and hashes, update the embedded
upstream text only when its verified source changes, then run the generator and
review the diff. Dependency advisory status and resolved versions can change
without this file changing, so recheck them for each candidate.
"""
    verify_explorer_notices_document(rendered, aspnet_runtime_notice)
    return rendered


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--assets",
        type=Path,
        default=None,
        help="Path to src/ServiceBusLite.Native restore project.assets.json",
    )
    parser.add_argument(
        "--rid",
        choices=SUPPORTED_RIDS,
        default=None,
        help="Require --assets to resolve this exact Native AOT target RID",
    )
    parser.add_argument(
        "--explorer-assets",
        type=Path,
        default=None,
        help="Path to src/ServiceBusLite.Explorer.Host restore project.assets.json",
    )
    parser.add_argument("--tool-assets", type=Path, default=None, help="Path to ServiceBusLite.Tool restore project.assets.json")
    parser.add_argument(
        "--mcp-assets",
        type=Path,
        default=None,
        help="Path to src/ServiceBusLite.Mcp restore project.assets.json",
    )
    parser.add_argument(
        "--explorer-publish",
        type=Path,
        default=None,
        help="Path to portable Explorer publish output directory to verify against restored assets",
    )
    parser.add_argument(
        "--explorer-version",
        default=None,
        help="Expected ServiceBusLite.Explorer.Host version when --explorer-publish is set",
    )
    parser.add_argument(
        "--packages",
        type=Path,
        default=None,
        help="NuGet global packages folder (default: $NUGET_PACKAGES or ~/.nuget/packages)",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true", help="Fail if the checked-in file differs")
    action.add_argument("--write", action="store_true", help="Rewrite THIRD-PARTY-NOTICES.md")
    args = parser.parse_args(argv)

    try:
        if args.assets is None and args.explorer_assets is None and args.mcp_assets is None and args.tool_assets is None:
            raise NoticeError("Pass --assets, --explorer-assets, --mcp-assets and/or --tool-assets")
        if args.write and args.assets is None:
            raise NoticeError("--write requires --assets")
        if args.rid is not None and args.assets is None:
            raise NoticeError("--rid requires --assets")
        if args.explorer_publish is not None and args.explorer_assets is None:
            raise NoticeError("--explorer-publish requires --explorer-assets")

        packages = (args.packages if args.packages is not None else default_packages_path()).resolve()

        if args.tool_assets is not None:
            verify_tool_assets(args.tool_assets.resolve(), packages)

        explorer_expected: dict[str, dict[str, object]] = {}
        explorer_texts: dict[str, dict[str, str]] | None = None
        if args.explorer_assets is not None:
            explorer_assets = args.explorer_assets.resolve()
            if not explorer_assets.is_file():
                raise NoticeError(f"Missing Explorer restore assets file: {explorer_assets}")
            explorer_expected, explorer_texts = verify_explorer_assets(explorer_assets, packages)
            verify_editor_bundle()
            if args.explorer_publish is not None:
                explorer_publish = args.explorer_publish.resolve()
                version = args.explorer_version or read_csproj_version(EXPLORER_CSPROJ)
                verify_explorer_publish(explorer_publish, packages, version)

        mcp_expected: dict[str, dict[str, object]] = {}
        if args.mcp_assets is not None:
            mcp_assets = args.mcp_assets.resolve()
            if not mcp_assets.is_file():
                raise NoticeError(f"Missing MCP restore assets file: {mcp_assets}")
            mcp_expected, _mcp_texts = verify_mcp_assets(mcp_assets, packages)

        if args.assets is None:
            if not NOTICES_PATH.is_file():
                raise NoticeError(f"Missing notices file: {NOTICES_PATH}")
            notices_text = NOTICES_PATH.read_text(encoding="utf-8")
            if args.tool_assets is not None and render_tool_notice() not in notices_text:
                raise NoticeError("Tool dependencies notice section is missing or out of date")
            if explorer_texts is not None:
                aspnet_notice = explorer_texts["Microsoft.AspNetCore.App.Internal.Assets"][
                    "THIRD-PARTY-NOTICES.TXT"
                ]
                verify_explorer_notices_document(notices_text, aspnet_notice)
            if mcp_expected:
                verify_mcp_notices_document(notices_text)
            summary_parts = []
            if args.tool_assets is not None:
                summary_parts.append("ServiceBusLite tool dependencies")
            if explorer_texts is not None:
                summary_parts.append(
                    f"{len(explorer_expected)} portable Explorer NuGet dependency"
                )
                summary_parts.append(f"{len(EDITOR_MODULES)} embedded JS modules")
            if mcp_expected:
                summary_parts.append(f"{len(mcp_expected)} optional MCP NuGet dependencies")
            print(f"Verified {', '.join(summary_parts)} and THIRD-PARTY-NOTICES.md.")
            return 0

        assets = args.assets.resolve()
        if not assets.is_file():
            raise NoticeError(f"Missing restore assets file: {assets}")
        expected, rids = verify_assets(assets, packages, expected_rid=args.rid)
        verify_packages(packages, expected, rids=rids)
        rendered = render(packages, rids, explorer_texts=explorer_texts)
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
        explorer_summary = (
            f" and {len(explorer_expected)} portable Explorer NuGet dependency"
            if explorer_expected
            else ""
        )
        mcp_summary = (
            f" and {len(mcp_expected)} optional MCP NuGet dependencies"
            if mcp_expected
            else ""
        )
        tool_summary = f" and {len(TOOL_PACKAGES)} tool-only dependencies" if args.tool_assets else ""
        print(
            f"Verified {len(expected)} restored NuGet dependencies ({sorted(rids)[0]})"
            f"{tool_summary}{explorer_summary}{mcp_summary}, {len(EDITOR_MODULES)} embedded JS modules, "
            "source hashes and THIRD-PARTY-NOTICES.md."
        )
        return 0
    except NoticeError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    raise SystemExit(main())
