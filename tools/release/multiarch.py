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
ARCH_SPECIFIC_APP_FILES = {
    "app/libe_sqlite3.so",
    "app/ServiceBusLite.deps.json",
    "app/ServiceBusLite.staticwebassets.endpoints.json",
}


def architecture_independent_app_files(files):
    """Return app payload entries that must match across CPU architectures.

    ReadyToRun assemblies, the target RID deps file, the native SQLite library and
    static-web-asset endpoint timestamps are architecture or build specific.
    """
    return {
        path: digest
        for path, digest in files.items()
        if path not in ARCH_SPECIFIC_APP_FILES
        and not (path.startswith("app/") and "/" not in path[4:] and path.endswith(".dll"))
    }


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
                or image["user"] != "1654" or image["entrypoint"] != ["dotnet", "ServiceBusLite.dll"]):
            raise release.CheckError(f"Incorrect runtime configuration for {arch}")
        files = image["appFileHashes"]
        shared = architecture_independent_app_files(files)
        if ("app/ServiceBusLite.dll" not in files
                or "app/libe_sqlite3.so" not in files
                or any(path.startswith("app/runtimes/") for path in files)
                or (payload is not None and (payload[0] != frozenset(files) or payload[1] != shared))):
            raise release.CheckError(f"Missing or inconsistent application files for {arch}")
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
