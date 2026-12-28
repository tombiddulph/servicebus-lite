#!/usr/bin/env python3
"""Map changed repository paths to selective Test workflow jobs."""

import os
import sys

SDKS = ("java", "python", "javascript", "go", "rust")
ALL = ("dotnet", *SDKS)
DOTNET_TESTS = {
    "ServiceBusLite.Tests",
    "ServiceBusLite.Testcontainers.Tests",
    "ServiceBusLite.Native.Tests",
    "ServiceBusLite.Management.Tests",
    "ServiceBusLite.Mcp.Tests",
    "ServiceBusLite.Explorer.Host.Tests",
    "ServiceBusLite.Aspire.Hosting.Tests",
    "ServiceBusLite.Aspire.Hosting.Azure.Tests",
    "ServiceBusLite.Aspire.Hosting.InProcess.Tests",
    "ServiceBusLite.Conformance",
    "LifecycleWorker",
    "identity",
    "architecture",
}

PURE_ROOT_DOCS = {
    "README.md",
    "CONTRIBUTING.md",
    "CODE_OF_CONDUCT.md",
    "SECURITY.md",
}
RELEASE_DOCS = {
    "docs/maintainers/release-policy.md",
    "docs/maintainers/release-runbook.md",
}


def ordinary_doc(path):
    if path in PURE_ROOT_DOCS:
        return True
    if path.startswith("docs/images/") and path.endswith(".png"):
        return True
    if not path.startswith("docs/") or not path.endswith(".md"):
        return False
    if path in RELEASE_DOCS or path.startswith("docs/release-notes/"):
        return False
    return True


def safe_path(path):
    if not path or path.startswith("/") or "\\" in path:
        return False
    return all(part not in ("", ".", "..") for part in path.split("/"))


def classify(paths):
    if not paths:
        return ALL
    selected = set()
    for path in paths:
        if not safe_path(path):
            return ALL
        parts = path.split("/")
        if path in {"docs/testing.md", "CHANGELOG.md"}:
            # Testing package readme and release input; neither affects the broker.
            selected.add("dotnet")
        elif ordinary_doc(path):
            continue
        elif len(parts) >= 3 and parts[:2] == ["tools", "docs"]:
            # Validated by the separate Docs workflow; unused by broker, packages or releases.
            continue
        elif len(parts) >= 3 and parts[0] == "tests" and parts[1] in SDKS:
            selected.add(parts[1])
        elif len(parts) >= 3 and parts[0] == "tests" and parts[1] in DOTNET_TESTS:
            selected.add("dotnet")
        else:
            return ALL
    return selected


if __name__ == "__main__":
    paths = [os.fsdecode(item) for item in sys.stdin.buffer.read().split(b"\0") if item]
    selected = classify(paths)
    for name in ALL:
        print(f"{name}={str(name in selected).lower()}")
    print(f"pack={str(any(name in selected for name in SDKS)).lower()}")
