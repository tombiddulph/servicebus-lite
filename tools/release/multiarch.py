"""Build or inspect a private Buildx OCI archive. No registry writes."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile

import private_rehearsal as release


INDEX = "application/vnd.oci.image.index.v1+json"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
RIDS = {"amd64": "linux-x64", "arm64": "linux-arm64"}
ELF_MACHINES = {"amd64": 62, "arm64": 183}
EXPECTED_APP_FILES = frozenset(release.IMAGE_APP_FILES)
ARCH_SPECIFIC_APP_FILES = {
    "app/ServiceBusLite.Native",
    "app/libe_sqlite3.so",
}
ARCH_INDEPENDENT_APP_FILES = EXPECTED_APP_FILES - ARCH_SPECIFIC_APP_FILES


def architecture_independent_app_files(files):
    """Return app payload entries that must match across CPU architectures.

    The native AOT executable and target RID SQLite library are ELF
    architecture-specific. The licence and notices are identical on both.
    """
    return {
        path: digest
        for path, digest in files.items()
        if path not in ARCH_SPECIFIC_APP_FILES
    }


def elf_payload_diagnostics(image, arch):
    """Require the native executable and SQLite library to match the image arch."""
    diagnostics = []
    entries = image.get("appEntries", {})
    expected_machine = ELF_MACHINES[arch]
    for name, expected_types in (("app/ServiceBusLite.Native", {2, 3}), ("app/libe_sqlite3.so", {3})):
        entry = entries.get(name)
        if not isinstance(entry, dict) or entry.get("type") != "file":
            diagnostics.append(f"{name} is not a regular file for linux/{arch}")
            continue
        elf = entry.get("elf")
        if (
            not isinstance(elf, dict)
            or elf.get("class") != 2
            or elf.get("endian") != 1
            or elf.get("type") not in expected_types
            or elf.get("machine") != expected_machine
        ):
            diagnostics.append(f"{name} is not a linux/{arch} ELF payload: {elf!r}")
    return diagnostics


def platforms(index):
    images = {}
    for item in index["manifests"]:
        platform = item["platform"]
        arch = platform["architecture"]
        if (item["mediaType"] != MANIFEST or platform["os"] != "linux"
                or arch not in RIDS or arch in images):
            raise release.CheckError("Unexpected or duplicate image platform")
        images[arch] = item
    if images.keys() != RIDS.keys():
        raise release.CheckError("Both linux/amd64 and linux/arm64 are required")
    return images


def blob(archive, descriptor):
    digest = descriptor["digest"]
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise release.CheckError("Invalid OCI digest")
    data = archive.extractfile("blobs/sha256/" + digest[7:]).read()
    if len(data) != descriptor["size"] or release.sha256_bytes(data) != digest[7:]:
        raise release.CheckError(f"Blob size or digest mismatch: {digest}")
    return data


def verify(path, commit, version):
    with tarfile.open(path) as archive:
        names = archive.getnames()
        if len(names) != len(set(names)) or any(not (m.isdir() or m.isfile()) for m in archive):
            raise release.CheckError("Unexpected OCI archive entries")
        # Buildx wraps the distributable index in an OCI layout index.
        root, = json.load(archive.extractfile("index.json"))["manifests"]
        if root["mediaType"] != INDEX:
            raise release.CheckError("Expected a multi-platform image index")
        images = platforms(json.loads(blob(archive, root)))
        for descriptor in images.values():
            manifest = json.loads(blob(archive, descriptor))
            blob(archive, manifest["config"])
            for layer in manifest["layers"]:
                blob(archive, layer)

    payload = None
    for arch, descriptor in images.items():
        inventory, errors = release.inspect_image(path, version, manifest_desc=descriptor)
        image = inventory["image"]
        if errors:
            raise release.CheckError("; ".join(errors))
        if (image["os"] != "linux" or image["architecture"] != arch
                or image["labels"].get(release.OCI_REVISION_LABEL) != commit
                or image["user"] not in ("1654", "1654:1654")
                or image["entrypoint"] != ["/app/ServiceBusLite.Native"]):
            raise release.CheckError(f"Incorrect runtime configuration for {arch}")
        elf_errors = elf_payload_diagnostics(image, arch)
        if elf_errors:
            raise release.CheckError("; ".join(elf_errors))
        files = image["appFileHashes"]
        shared = architecture_independent_app_files(files)
        if (set(files) != EXPECTED_APP_FILES
                or set(shared) != ARCH_INDEPENDENT_APP_FILES
                or not ARCH_SPECIFIC_APP_FILES <= set(files)
                or (payload is not None and (payload[0] != frozenset(files) or payload[1] != shared))):
            raise release.CheckError(f"Missing or inconsistent native application files for {arch}")
        payload = (frozenset(files), shared)
    return {
        "commit": commit, "version": version, "archiveSha256": release.sha256_file(path),
        "index": root["digest"], "manifests": {f"linux/{a}": d["digest"] for a, d in images.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["build", "verify"])
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    commit, _, clean = release.repo_state(release.ROOT)
    versions = release.read_versions(release.ROOT)
    if not clean or len(set(versions)) != 1 or not release.VERSION_RE.fullmatch(versions[0]):
        raise release.CheckError("Use a clean checkout with matching versions")
    version = versions[0]
    directory = args.directory.absolute()
    path = directory / f"servicebus-lite-{version}.multi.oci.tar"
    report = directory / "multiarch.json"
    if args.operation == "build":
        os.umask(0o077)
        release.create_new_staging_dir(directory, release.ROOT)
        with path.open("xb") as output:
            subprocess.run([
                "docker", "buildx", "build", "--platform", "linux/amd64,linux/arm64",
                "--provenance=false", "--output", "type=oci,dest=-",
                "--label", f"{release.OCI_REVISION_LABEL}={commit}",
                "--tag", f"servicebus-lite:{version}", ".",
            ], cwd=release.ROOT, stdout=output, check=True)
    result = verify(path, commit, version)
    if args.operation == "build":
        with report.open("x", encoding="utf-8") as output:
            json.dump(result, output, indent=2)
    elif json.loads(report.read_text(encoding="utf-8")) != result:
        raise release.CheckError("Archive differs from recorded multi-platform build")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
