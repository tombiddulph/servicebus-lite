"""Validate the runner archives and package the portable Explorer for GitHub."""

import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import zipfile

import private_rehearsal as release


RIDS = ("linux-x64", "linux-arm64", "win-x64", "win-arm64", "osx-arm64")
NOTICES = ("LICENSE", "THIRD-PARTY-NOTICES.md")
HOST = "ServiceBusLite.Explorer.Host"


def native_name(version, rid):
    suffix = ".zip" if rid.startswith("win-") else ".tar.gz"
    return f"servicebus-lite-{version}-{rid}{suffix}"


def names(version):
    return (*(native_name(version, rid) for rid in RIDS), f"servicebus-lite-{version}-explorer.zip")


def check_native(path, version, rid):
    windows = rid.startswith("win-")
    broker = "ServiceBusLite.Native" + (".exe" if windows else "")
    sqlite = {"win": "e_sqlite3.dll", "linux": "libe_sqlite3.so",
              "osx": "libe_sqlite3.dylib"}[rid.split("-")[0]]
    expected = {*NOTICES, "README.txt", broker, sqlite}
    if windows:
        with zipfile.ZipFile(path) as archive:
            items = archive.infolist()
            if (len(items) != len(expected) or set(archive.namelist()) != expected
                    # Reject Windows directories/reparse points and Unix non-regular files.
                    or any(not i.file_size or i.external_attr & 0x410
                           or (i.external_attr >> 28) not in (0, 8) for i in items)
                    or archive.testzip() is not None):
                raise release.CheckError(f"Invalid Windows payload: {path}")
            texts = {name: archive.read(name) for name in (*NOTICES, "README.txt")}
    else:
        with tarfile.open(path, "r:gz") as archive:
            items = archive.getmembers()
            if (len(items) != len(expected) or set(archive.getnames()) != expected
                    or any(not i.isfile() or not i.size for i in items)
                    or not archive.getmember(broker).mode & 0o100):
                raise release.CheckError(f"Invalid Unix payload: {path}")
            texts = {name: archive.extractfile(name).read() for name in (*NOTICES, "README.txt")}
    if texts["README.txt"].splitlines()[0] != f"Service Bus Lite {version} ({rid})".encode():
        raise release.CheckError(f"Wrong build in {path}")
    for name in NOTICES:
        if texts[name].replace(b"\r\n", b"\n") != (release.ROOT / name).read_bytes():
            raise release.CheckError(f"Wrong {name} in {path}")


def collect_native(directory, assets, version, rid):
    name = native_name(version, rid)
    source = directory / name
    entries = list(directory.iterdir())
    if ({p.name for p in entries} != {name, name + ".sha256"}
            or any(p.is_symlink() or not p.is_file() for p in entries)
            or (directory / (name + ".sha256")).read_text() != f"{release.sha256_file(source)}  {name}\n"):
        raise release.CheckError(f"Missing or altered runner output for {rid}")
    check_native(source, version, rid)
    shutil.copyfile(source, assets / name)


def package_explorer(directory, target, version):
    inventory, errors = release.inspect_explorer_host_publish(directory)
    if errors:
        raise release.CheckError("; ".join(errors))
    deps = json.loads((directory / f"{HOST}.deps.json").read_text())
    if f"{HOST}/{version}" not in deps["libraries"]:
        raise release.CheckError("Explorer version mismatch")
    allowed = {*release.EXPLORER_HOST_REQUIRED_FILES, f"{HOST}.staticwebassets.endpoints.json"}
    with zipfile.ZipFile(target, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for item in inventory["entries"]:
            name = item["path"]
            if name not in allowed and not name.startswith("wwwroot/"):
                raise release.CheckError(f"Unexpected Explorer file: {name}")
            archive.write(directory / name, name)
        for name in NOTICES:
            archive.write(release.ROOT / name, name)
        archive.writestr("README.txt", f"Service Bus Lite Explorer {version} requires ASP.NET Core 11.\n"
                         "Start the local broker with SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true.\n"
                         f"As the same user run: dotnet {HOST}.dll\nhttp://127.0.0.1:5301/$explorer/\n")


def smoke(broker, explorer):
    with tempfile.TemporaryDirectory() as work:
        with tarfile.open(broker) as archive:
            archive.extractall(Path(work) / "broker", filter="data")
        with zipfile.ZipFile(explorer) as archive:
            archive.extractall(Path(work) / "ui")
        subprocess.run(["dotnet", "run", "--file", "tests/native/restart.cs", "-c", "Release", "--",
                        Path(work) / "broker/ServiceBusLite.Native", Path(work) / "ui" / f"{HOST}.dll"],
                       cwd=release.ROOT, check=True)


def stage(temp, assets, version):
    for rid in RIDS:
        collect_native(temp / "native" / f"candidate-{rid}", assets, version, rid)
    explorer = assets / names(version)[-1]
    package_explorer(temp / "rehearsal/publish-explorer-host", explorer, version)
    smoke(assets / native_name(version, "linux-x64"), explorer)
