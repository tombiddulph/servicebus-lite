import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import multiarch


VERSION = multiarch.release.read_versions(multiarch.release.ROOT)[0]
VERSION_LABEL = f'org.opencontainers.image.version="{VERSION}"'
COMMIT = "1" * 40


def make_elf(arch: str, *, elf_type: int = 3, payload: bytes = b"payload") -> bytes:
    header = bytearray(64)
    header[0:4] = b"\x7fELF"
    header[4] = 2  # 64-bit
    header[5] = 1  # little-endian
    header[16:18] = elf_type.to_bytes(2, "little")
    header[18:20] = multiarch.ELF_MACHINES[arch].to_bytes(2, "little")
    return bytes(header) + payload


def make_tar_bytes(entries: list[tuple], *, compress: bool = False) -> bytes:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as archive:
        for item in entries:
            name, kind, mode, uid, gid, data = item
            info = tarfile.TarInfo(name)
            info.mode = mode
            info.uid = uid
            info.gid = gid
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                archive.addfile(info)
            elif kind == "symlink":
                info.type = tarfile.SYMTYPE
                info.linkname = data if isinstance(data, str) else data.decode("utf-8")
                archive.addfile(info)
            elif kind == "file":
                raw_bytes = data.encode("utf-8") if isinstance(data, str) else data
                info.size = len(raw_bytes)
                archive.addfile(info, io.BytesIO(raw_bytes))
            else:
                raise AssertionError(f"Unsupported entry kind: {kind}")
    uncompressed = raw.getvalue()
    return gzip.compress(uncompressed, mtime=0) if compress else uncompressed


class MultiarchFixtureMixin:
    def init_repo_and_candidates(self, root: Path, *, version: str = VERSION) -> tuple[Path, Path]:
        repo = root / "repo"
        repo.mkdir()
        dockerfile_text = (multiarch.release.ROOT / "Dockerfile").read_text(encoding="utf-8")
        if version != VERSION:
            dockerfile_text = dockerfile_text.replace(
                VERSION_LABEL,
                f'org.opencontainers.image.version="{version}"',
            )
        (repo / "Dockerfile").write_text(dockerfile_text, encoding="utf-8")
        self.license_bytes = b"Apache License Version 2.0\nfixture license\n"
        self.notices_bytes = b"# Third-Party Notices\nfixture notices\n"
        (repo / "LICENSE").write_bytes(self.license_bytes)
        (repo / "THIRD-PARTY-NOTICES.md").write_bytes(self.notices_bytes)

        self.broker_bytes = {
            "amd64": make_elf("amd64", elf_type=3, payload=b"amd64-native-broker-v1"),
            "arm64": make_elf("arm64", elf_type=2, payload=b"arm64-native-broker-v1"),
        }
        self.sqlite_bytes = {
            "amd64": make_elf("amd64", elf_type=3, payload=b"amd64-sqlite-v1"),
            "arm64": make_elf("arm64", elf_type=3, payload=b"arm64-sqlite-v1"),
        }

        candidates_dir = root / "native"
        candidates_dir.mkdir()
        for arch, rid in multiarch.RIDS.items():
            self.write_candidate_artifact(
                candidates_dir / f"candidate-{rid}",
                rid=rid,
                version=version,
                broker=self.broker_bytes[arch],
                sqlite=self.sqlite_bytes[arch],
            )
        # Non-Linux sibling candidate directories from actions/download-artifact must be ignored.
        win_dir = candidates_dir / "candidate-win-x64"
        win_dir.mkdir()
        (win_dir / f"servicebus-lite-{version}-win-x64.zip").write_bytes(b"zip")
        return repo, candidates_dir

    def write_candidate_artifact(
        self,
        directory: Path,
        *,
        rid: str,
        version: str = VERSION,
        broker: bytes,
        sqlite: bytes,
        broker_mode: int = 0o755,
        readme_first_line: str | None = None,
        license_bytes: bytes | None = None,
        notices_bytes: bytes | None = None,
        extra_entries: list[tuple] | None = None,
        omit_members: set[str] | None = None,
        write_sidecar: bool = True,
    ) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        name = multiarch.candidate_tarball_name(version, rid)
        tar_path = directory / name
        header = readme_first_line or f"Service Bus Lite {version} ({rid})"
        entries = [
            ("ServiceBusLite.Native", "file", broker_mode, 0, 0, broker),
            ("libe_sqlite3.so", "file", 0o644, 0, 0, sqlite),
            ("LICENSE", "file", 0o644, 0, 0, self.license_bytes if license_bytes is None else license_bytes),
            (
                "THIRD-PARTY-NOTICES.md",
                "file",
                0o644,
                0,
                0,
                self.notices_bytes if notices_bytes is None else notices_bytes,
            ),
            ("README.txt", "file", 0o644, 0, 0, f"{header}\nKeep SQLite beside broker.\n".encode("utf-8")),
        ]
        if omit_members:
            entries = [e for e in entries if e[0] not in omit_members]
        if extra_entries:
            entries.extend(extra_entries)
        tar_path.write_bytes(make_tar_bytes(entries, compress=True))
        if write_sidecar:
            digest = multiarch.release.sha256_file(tar_path)
            (directory / f"{name}.sha256").write_text(f"{digest}  {name}\n", encoding="utf-8")
        return tar_path

    def base_layer_entries(self, arch: str) -> list[tuple]:
        triplet = "x86_64-linux-gnu" if arch == "amd64" else "aarch64-linux-gnu"
        return [
            ("etc", "dir", 0o755, 0, 0, b""),
            ("etc/passwd", "file", 0o644, 0, 0, b"root:x:0:0:root:/root:/sbin/nologin\napp:x:1654:1654::/home/app:/sbin/nologin\n"),
            ("etc/ssl/certs/ca-certificates.crt", "file", 0o644, 0, 0, b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"),
            (f"usr/lib/{triplet}/libc.so.6", "file", 0o644, 0, 0, b"glibc"),
            (f"usr/lib/{triplet}/libssl.so.3", "file", 0o644, 0, 0, b"libssl"),
            (f"usr/lib/{triplet}/libcrypto.so.3", "file", 0o644, 0, 0, b"libcrypto"),
            (f"usr/lib/{triplet}/libz.so.1.3.1", "file", 0o644, 0, 0, b"zlib"),
            (f"usr/lib/{triplet}/libz.so.1", "symlink", 0o777, 0, 0, "libz.so.1.3.1"),
        ]

    def app_layer_entries(
        self,
        arch: str,
        *,
        broker: bytes | None = None,
        sqlite: bytes | None = None,
        app_uid: int = 0,
        app_mode: int = 0o755,
        binary_uid: int = 0,
        binary_mode: int = 0o755,
        notice_uid: int = 0,
        notice_mode: int = 0o644,
        data_uid: int = 1654,
        data_gid: int = 1654,
        data_mode: int = 0o755,
        include_data: bool = True,
        extra_entries: list[tuple] | None = None,
    ) -> list[tuple]:
        entries = [
            ("app", "dir", app_mode, app_uid, app_uid, b""),
            (
                "app/ServiceBusLite.Native",
                "file",
                binary_mode,
                binary_uid,
                binary_uid,
                self.broker_bytes[arch] if broker is None else broker,
            ),
            (
                "app/libe_sqlite3.so",
                "file",
                binary_mode,
                binary_uid,
                binary_uid,
                self.sqlite_bytes[arch] if sqlite is None else sqlite,
            ),
            ("app/LICENSE", "file", notice_mode, notice_uid, notice_uid, self.license_bytes),
            ("app/THIRD-PARTY-NOTICES.md", "file", notice_mode, notice_uid, notice_uid, self.notices_bytes),
        ]
        if include_data:
            entries.append(("data", "dir", data_mode, data_uid, data_gid, b""))
        if extra_entries:
            entries.extend(extra_entries)
        return entries

    def build_oci_archive_bytes(
        self,
        repo: Path,
        *,
        version: str = VERSION,
        commit: str = COMMIT,
        per_arch_layers: dict[str, list[list[tuple]]] | None = None,
        config_overrides: dict[str, dict] | None = None,
        extra_index_manifests: list[dict] | None = None,
        extra_archive_files: dict[str, bytes] | None = None,
        layout_version: str = "1.0.0",
    ) -> bytes:
        runtime = multiarch.parse_runtime_dockerfile(repo, version)
        blobs: dict[str, bytes] = {}

        def put_blob(data: bytes, media_type: str, **extra) -> dict:
            digest = "sha256:" + hashlib.sha256(data).hexdigest()
            blobs[digest[7:]] = data
            return {"mediaType": media_type, "digest": digest, "size": len(data), **extra}

        manifest_descriptors = []
        for arch in ("amd64", "arm64"):
            layer_specs = (
                per_arch_layers[arch]
                if per_arch_layers and arch in per_arch_layers
                else [self.base_layer_entries(arch), self.app_layer_entries(arch)]
            )
            layer_descriptors = []
            diff_ids = []
            for entries in layer_specs:
                uncompressed = make_tar_bytes(entries, compress=False)
                diff_ids.append("sha256:" + hashlib.sha256(uncompressed).hexdigest())
                compressed = gzip.compress(uncompressed, mtime=0)
                layer_descriptors.append(
                    put_blob(compressed, "application/vnd.oci.image.layer.v1.tar+gzip")
                )

            cfg_obj = {
                "architecture": arch,
                "os": "linux",
                "config": {
                    "User": runtime.user,
                    "WorkingDir": runtime.workdir,
                    "Entrypoint": list(runtime.entrypoint),
                    "ExposedPorts": {f"{p}/tcp": {} for p in runtime.ports},
                    "Env": [
                        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                        "APP_UID=1654",
                        "DOTNET_RUNNING_IN_CONTAINER=true",
                        "DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=true",
                    ],
                    "Labels": {**runtime.labels, multiarch.release.OCI_REVISION_LABEL: commit},
                },
                "rootfs": {"type": "layers", "diff_ids": diff_ids},
            }
            if config_overrides and arch in config_overrides:
                override = config_overrides[arch]
                for key, val in override.items():
                    if key == "config":
                        cfg_obj["config"].update(val)
                    elif key == "rootfs":
                        cfg_obj["rootfs"].update(val)
                    else:
                        cfg_obj[key] = val

            config_desc = put_blob(
                json.dumps(cfg_obj, separators=(",", ":")).encode("utf-8"),
                multiarch.CONFIG,
            )
            manifest_obj = {
                "schemaVersion": 2,
                "mediaType": multiarch.MANIFEST,
                "config": config_desc,
                "layers": layer_descriptors,
            }
            manifest_descriptors.append(
                put_blob(
                    json.dumps(manifest_obj, separators=(",", ":")).encode("utf-8"),
                    multiarch.MANIFEST,
                    platform={"os": "linux", "architecture": arch},
                )
            )

        if extra_index_manifests:
            manifest_descriptors.extend(extra_index_manifests)

        dist_index = {
            "schemaVersion": 2,
            "mediaType": multiarch.INDEX,
            "manifests": manifest_descriptors,
        }
        dist_desc = put_blob(
            json.dumps(dist_index, separators=(",", ":")).encode("utf-8"),
            multiarch.INDEX,
            annotations={"org.opencontainers.image.ref.name": version},
        )
        wrapper_index = {
            "schemaVersion": 2,
            "mediaType": multiarch.INDEX,
            "manifests": [dist_desc],
        }

        out = io.BytesIO()
        with tarfile.open(fileobj=out, mode="w") as outer:
            for directory_name in ("blobs", "blobs/sha256"):
                info = tarfile.TarInfo(directory_name)
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                outer.addfile(info)

            def add_regular(name: str, data: bytes) -> None:
                info = tarfile.TarInfo(name)
                info.size = len(data)
                info.mode = 0o644
                outer.addfile(info, io.BytesIO(data))

            add_regular("oci-layout", json.dumps({"imageLayoutVersion": layout_version}).encode("utf-8"))
            add_regular("index.json", json.dumps(wrapper_index, separators=(",", ":")).encode("utf-8"))
            for hex_digest, blob_bytes in sorted(blobs.items()):
                add_regular(f"blobs/sha256/{hex_digest}", blob_bytes)
            if extra_archive_files:
                for extra_name, extra_bytes in extra_archive_files.items():
                    add_regular(extra_name, extra_bytes)
        return out.getvalue()


class MultiarchTests(unittest.TestCase):
    def test_exact_platforms(self):
        def image(arch):
            return {"mediaType": multiarch.MANIFEST, "platform": {"os": "linux", "architecture": arch}}

        amd, arm = image("amd64"), image("arm64")
        self.assertEqual(multiarch.platforms({"manifests": [arm, amd]}), {"amd64": amd, "arm64": arm})
        for entries in ([arm], [amd, amd], [amd, arm, image("arm")], [amd, arm, arm]):
            with self.assertRaises(multiarch.release.CheckError):
                multiarch.platforms({"manifests": entries})

    def test_tampered_blob(self):
        archive = Mock()
        archive.extractfile.return_value = io.BytesIO(b"changed")
        with self.assertRaises(multiarch.release.CheckError):
            multiarch.blob(archive, {"size": 7, "digest": "sha256:" + "0" * 64})
        for bad_desc in ({}, {"digest": "sha256:" + "0" * 64}, {"digest": "sha256:" + "0" * 64, "size": True}):
            with self.assertRaises(multiarch.release.CheckError):
                multiarch.blob(archive, bad_desc)
        for bad_index in ({}, {"manifests": "bad"}, {"manifests": [{}]}, {"manifests": [{"platform": "bad"}]}):
            with self.assertRaises(multiarch.release.CheckError):
                multiarch.platforms(bad_index)

    def test_architecture_independent_app_files(self):
        amd = {
            "app/ServiceBusLite.Native": "amd-executable",
            "app/libe_sqlite3.so": "amd-sqlite",
            "app/LICENSE": "license",
            "app/THIRD-PARTY-NOTICES.md": "notices",
        }
        arm = dict(amd)
        arm.update({
            "app/ServiceBusLite.Native": "arm-executable",
            "app/libe_sqlite3.so": "arm-sqlite",
        })
        self.assertEqual(
            multiarch.architecture_independent_app_files(amd),
            multiarch.architecture_independent_app_files(arm))
        self.assertEqual(
            {"app/LICENSE": "license", "app/THIRD-PARTY-NOTICES.md": "notices"},
            multiarch.architecture_independent_app_files(amd))

    def test_elf_payload_matches_platform_architecture(self):
        def image(arch):
            executable_machine = {"amd64": 62, "arm64": 183}[arch]
            return {
                "appEntries": {
                    "app/ServiceBusLite.Native": {
                        "type": "file",
                        "elf": {"class": 2, "endian": 1, "type": 3, "machine": executable_machine},
                    },
                    "app/libe_sqlite3.so": {
                        "type": "file",
                        "elf": {"class": 2, "endian": 1, "type": 3, "machine": executable_machine},
                    },
                }
            }

        for arch in ("amd64", "arm64"):
            with self.subTest(arch=arch):
                self.assertEqual(multiarch.elf_payload_diagnostics(image(arch), arch), [])
        self.assertTrue(multiarch.elf_payload_diagnostics(image("amd64"), "arm64"))
        self.assertTrue(multiarch.elf_payload_diagnostics(image("arm64"), "amd64"))
        broken = image("amd64")
        broken["appEntries"]["app/ServiceBusLite.Native"]["elf"]["type"] = 1
        self.assertTrue(multiarch.elf_payload_diagnostics(broken, "amd64"))
        missing = image("amd64")
        del missing["appEntries"]["app/libe_sqlite3.so"]
        self.assertTrue(multiarch.elf_payload_diagnostics(missing, "amd64"))


class RuntimeDockerfileTests(unittest.TestCase):
    def test_parses_root_dockerfile_runtime_stage_and_renders_without_run(self):
        runtime = multiarch.parse_runtime_dockerfile(multiarch.release.ROOT, VERSION)
        self.assertTrue(runtime.base_image.startswith("mcr.microsoft.com/dotnet/runtime-deps:"))
        self.assertIn("chiseled", runtime.base_image)
        self.assertRegex(runtime.base_digest, r"^sha256:[0-9a-f]{64}$")
        self.assertEqual(runtime.workdir, "/app")
        self.assertEqual(runtime.binary_chmod, "0755")
        self.assertEqual(runtime.notice_chmod, "0644")
        self.assertEqual(runtime.data_chown, "1654:1654")
        self.assertEqual(runtime.user, "1654")
        self.assertEqual(set(runtime.ports), {"5672", "5300"})
        self.assertEqual(runtime.entrypoint, ("/app/ServiceBusLite.Native",))
        self.assertEqual(runtime.labels["org.opencontainers.image.version"], VERSION)
        self.assertEqual(runtime.labels["org.opencontainers.image.source"], multiarch.release.REPO_URL)
        self.assertEqual(runtime.labels["org.opencontainers.image.licenses"], "Apache-2.0")

        rendered = multiarch.render_assembly_dockerfile(runtime)
        instructions = multiarch.parse_dockerfile_instructions(rendered)
        self.assertFalse(any(i.upper().startswith("RUN ") for i in instructions))
        self.assertIn(f"FROM {runtime.base_reference} AS runtime", instructions)
        self.assertIn("ARG TARGETARCH", instructions)
        self.assertIn(
            "COPY --chmod=0755 ${TARGETARCH}/ServiceBusLite.Native ${TARGETARCH}/libe_sqlite3.so ./",
            instructions,
        )
        self.assertIn("COPY --chmod=0644 LICENSE THIRD-PARTY-NOTICES.md ./", instructions)
        self.assertIn("COPY --chown=1654:1654 data/ /data/", instructions)
        self.assertIn('ENTRYPOINT ["/app/ServiceBusLite.Native"]', instructions)

    def test_rejects_unpinned_or_unsafe_runtime_dockerfile_changes(self):
        original = (multiarch.release.ROOT / "Dockerfile").read_text(encoding="utf-8")
        runtime = multiarch.parse_runtime_dockerfile(multiarch.release.ROOT, VERSION)
        new_digest = "sha256:" + "e" * 64
        updated = original.replace(runtime.base_digest, new_digest)

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            dockerfile = repo / "Dockerfile"
            dockerfile.write_text(updated, encoding="utf-8")
            reparsed = multiarch.parse_runtime_dockerfile(repo, VERSION)
            self.assertEqual(reparsed.base_digest, new_digest)

            invalid_mutations = {
                "unpinned-runtime": original.replace(f"@{runtime.base_digest}", ""),
                "latest-tag": original.replace(runtime.base_image, "mcr.microsoft.com/dotnet/runtime-deps:latest"),
                "non-chiseled": original.replace(runtime.base_image, "mcr.microsoft.com/dotnet/runtime-deps:11.0.1"),
                "single-platform-runtime": original.replace(
                    f"FROM {runtime.base_reference} AS runtime",
                    f"FROM --platform=linux/amd64 {runtime.base_reference} AS runtime",
                ),
                "run-in-runtime": original + "\nRUN echo emulated\n",
                "debug-copy": original.replace(
                    'ENTRYPOINT ["/app/ServiceBusLite.Native"]',
                    'COPY --from=build /app/publish/ServiceBusLite.Native.dbg ./\nENTRYPOINT ["/app/ServiceBusLite.Native"]',
                ),
                "managed-entrypoint": original.replace(
                    'ENTRYPOINT ["/app/ServiceBusLite.Native"]',
                    'ENTRYPOINT ["dotnet", "ServiceBusLite.dll"]',
                ),
                "workdir-not-root": original.replace("USER root\nWORKDIR /app", "USER 1654\nWORKDIR /app"),
                "final-user-root": original.replace("USER 1654\nEXPOSE", "USER root\nEXPOSE"),
                "wrong-ports": original.replace("EXPOSE 5672 5300", "EXPOSE 5672 8080"),
                "wrong-version-label": original.replace(
                    VERSION_LABEL,
                    'org.opencontainers.image.version="9.9.9"',
                ),
                "hardcoded-revision": original.replace(
                    VERSION_LABEL,
                    f'{VERSION_LABEL} org.opencontainers.image.revision="{COMMIT}"',
                ),
                "dangling-continuation": original + "\n\\",
            }
            for case_name, bad_text in invalid_mutations.items():
                with self.subTest(case=case_name):
                    dockerfile.write_text(bad_text, encoding="utf-8")
                    with self.assertRaises(multiarch.release.CheckError):
                        multiarch.parse_runtime_dockerfile(repo, VERSION)


class CandidateAndAssemblyTests(MultiarchFixtureMixin, unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.repo, self.candidates_dir = self.init_repo_and_candidates(self.root)

    def test_loads_actions_and_flat_candidate_tarballs(self):
        loaded = multiarch.load_linux_candidates(self.candidates_dir, VERSION, repo=self.repo)
        self.assertEqual(set(loaded), {"amd64", "arm64"})
        for arch in ("amd64", "arm64"):
            self.assertEqual(loaded[arch].broker_bytes, self.broker_bytes[arch])
            self.assertEqual(loaded[arch].sqlite_bytes, self.sqlite_bytes[arch])

        flat = self.root / "flat"
        flat.mkdir()
        for arch, rid in multiarch.RIDS.items():
            src = self.candidates_dir / f"candidate-{rid}" / multiarch.candidate_tarball_name(VERSION, rid)
            (flat / src.name).write_bytes(src.read_bytes())
            (flat / f"{src.name}.sha256").write_text(
                (self.candidates_dir / f"candidate-{rid}" / f"{src.name}.sha256").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
        flat_loaded = multiarch.load_linux_candidates(flat, VERSION, repo=self.repo)
        self.assertEqual(flat_loaded["amd64"].broker_bytes, self.broker_bytes["amd64"])
        self.assertEqual(flat_loaded["arm64"].broker_bytes, self.broker_bytes["arm64"])

    def test_rejects_tampered_swapped_or_malformed_candidate_tarballs(self):
        # 1. Tampered tarball fails .sha256 sidecar verification.
        arm_tar = (
            self.candidates_dir
            / "candidate-linux-arm64"
            / multiarch.candidate_tarball_name(VERSION, "linux-arm64")
        )
        original_bytes = arm_tar.read_bytes()
        arm_tar.write_bytes(original_bytes + b"tampered")
        with self.assertRaisesRegex(multiarch.release.CheckError, "checksum"):
            multiarch.load_linux_candidates(self.candidates_dir, VERSION, repo=self.repo)
        arm_tar.write_bytes(original_bytes)

        # 2. Extra file in candidate directory fails closed.
        extra_file = self.candidates_dir / "candidate-linux-x64" / "extra.txt"
        extra_file.write_text("unexpected", encoding="utf-8")
        with self.assertRaisesRegex(multiarch.release.CheckError, "runner output"):
            multiarch.load_linux_candidates(self.candidates_dir, VERSION, repo=self.repo)
        extra_file.unlink()

        # 3. Swapped ELF architecture inside candidate tarball (even with matching .sha256) fails closed.
        bad_root = self.root / "bad-swapped"
        self.write_candidate_artifact(
            bad_root / "candidate-linux-x64",
            rid="linux-x64",
            broker=self.broker_bytes["amd64"],
            sqlite=self.sqlite_bytes["amd64"],
        )
        self.write_candidate_artifact(
            bad_root / "candidate-linux-arm64",
            rid="linux-arm64",
            broker=self.broker_bytes["amd64"],  # wrong arch!
            sqlite=self.sqlite_bytes["arm64"],
        )
        with self.assertRaisesRegex(multiarch.release.CheckError, "linux/arm64 ELF"):
            multiarch.load_linux_candidates(bad_root, VERSION, repo=self.repo)

        # 4. Non-executable broker, wrong README version/RID, altered notice, or extra tar member fails closed.
        bad_cases = [
            {"broker_mode": 0o644},
            {"readme_first_line": f"Service Bus Lite {VERSION} (linux-x64)"},
            {"readme_first_line": "Service Bus Lite 9.9.9 (linux-arm64)"},
            {"license_bytes": b"altered license\n"},
            {"extra_entries": [("ServiceBusLite.Native.dbg", "file", 0o644, 0, 0, b"dbg")]},
            {"omit_members": {"libe_sqlite3.so"}},
        ]
        for index, kwargs in enumerate(bad_cases):
            with self.subTest(case=index):
                case_dir = self.root / f"bad-case-{index}"
                self.write_candidate_artifact(
                    case_dir / "candidate-linux-x64",
                    rid="linux-x64",
                    broker=self.broker_bytes["amd64"],
                    sqlite=self.sqlite_bytes["amd64"],
                )
                self.write_candidate_artifact(
                    case_dir / "candidate-linux-arm64",
                    rid="linux-arm64",
                    broker=self.broker_bytes["arm64"],
                    sqlite=self.sqlite_bytes["arm64"],
                    **kwargs,
                )
                with self.assertRaises(multiarch.release.CheckError):
                    multiarch.load_linux_candidates(case_dir, VERSION, repo=self.repo)

    def test_build_stages_exact_candidate_bytes_without_recompiling_and_verifies_output(self):
        staging = self.root / "multi"
        captured = {}

        def fake_buildx(command, *, cwd, stdout, check):
            self.assertTrue(check)
            context = Path(cwd)
            self.assertNotEqual(context.resolve(), self.repo.resolve())
            self.assertEqual(command[:3], ["docker", "buildx", "build"])
            self.assertIn("--platform", command)
            self.assertEqual(command[command.index("--platform") + 1], "linux/amd64,linux/arm64")
            self.assertIn("--provenance=false", command)
            self.assertIn("--sbom=false", command)
            self.assertIn(f"{multiarch.release.OCI_REVISION_LABEL}={COMMIT}", command)
            self.assertEqual(command[-1], str(context))

            dockerfile_text = (context / "Dockerfile").read_text(encoding="utf-8")
            self.assertNotIn("dotnet publish", dockerfile_text)
            self.assertFalse(
                any(i.upper().startswith("RUN ") for i in multiarch.parse_dockerfile_instructions(dockerfile_text))
            )
            captured["amd64_broker"] = (context / "amd64/ServiceBusLite.Native").read_bytes()
            captured["amd64_sqlite"] = (context / "amd64/libe_sqlite3.so").read_bytes()
            captured["arm64_broker"] = (context / "arm64/ServiceBusLite.Native").read_bytes()
            captured["arm64_sqlite"] = (context / "arm64/libe_sqlite3.so").read_bytes()
            self.assertEqual(list((context / "data").iterdir()), [])

            archive_bytes = self.build_oci_archive_bytes(self.repo)
            stdout.write(archive_bytes)

        with patch.object(multiarch.subprocess, "run", side_effect=fake_buildx) as run_mock:
            result = multiarch.build(staging, self.candidates_dir, COMMIT, VERSION, repo=self.repo)
            run_mock.assert_called_once()

        self.assertEqual(captured["amd64_broker"], self.broker_bytes["amd64"])
        self.assertEqual(captured["amd64_sqlite"], self.sqlite_bytes["amd64"])
        self.assertEqual(captured["arm64_broker"], self.broker_bytes["arm64"])
        self.assertEqual(captured["arm64_sqlite"], self.sqlite_bytes["arm64"])

        tar_path = staging / f"servicebus-lite-{VERSION}.multi.oci.tar"
        report_path = staging / "multiarch.json"
        self.assertTrue(tar_path.is_file())
        self.assertTrue(report_path.is_file())
        self.assertEqual(json.loads(report_path.read_text(encoding="utf-8")), result)
        self.assertEqual(
            multiarch.verify(tar_path, COMMIT, VERSION, candidates=self.candidates_dir, repo=self.repo),
            result,
        )

    def test_verify_enforces_candidate_byte_identity_and_sibling_tarball_detection(self):
        # Assemble an archive where arm64 SQLite differs by 1 byte from the candidate tarball
        # (still a valid arm64 shared-object ELF with valid OCI digests everywhere).
        altered_arm_sqlite = make_elf("arm64", elf_type=3, payload=b"arm64-sqlite-DIFFERENT")
        archive_bytes = self.build_oci_archive_bytes(
            self.repo,
            per_arch_layers={
                "amd64": [self.base_layer_entries("amd64"), self.app_layer_entries("amd64")],
                "arm64": [
                    self.base_layer_entries("arm64"),
                    self.app_layer_entries("arm64", sqlite=altered_arm_sqlite),
                ],
            },
        )
        standalone_dir = self.root / "standalone"
        standalone_dir.mkdir()
        oci_path = standalone_dir / f"servicebus-lite-{VERSION}.multi.oci.tar"
        oci_path.write_bytes(archive_bytes)

        # Explicitly passing candidates catches the 1-byte SQLite difference.
        with self.assertRaisesRegex(multiarch.release.CheckError, "libe_sqlite3.so bytes differ"):
            multiarch.verify(oci_path, COMMIT, VERSION, candidates=self.candidates_dir, repo=self.repo)

        # Placing sibling Linux tarballs in the same directory (as promotion.py bundle/verify does)
        # automatically enforces candidate byte-identity without passing candidates explicitly.
        assets_dir = self.root / "assets"
        assets_dir.mkdir()
        assets_oci = assets_dir / oci_path.name
        assets_oci.write_bytes(archive_bytes)
        for rid in multiarch.RIDS.values():
            name = multiarch.candidate_tarball_name(VERSION, rid)
            (assets_dir / name).write_bytes(
                (self.candidates_dir / f"candidate-{rid}" / name).read_bytes()
            )
        with self.assertRaisesRegex(multiarch.release.CheckError, "libe_sqlite3.so bytes differ"):
            multiarch.verify(assets_oci, COMMIT, VERSION, repo=self.repo)

        # Matching archive bytes pass both explicit candidate verification and sibling auto-verification.
        good_bytes = self.build_oci_archive_bytes(self.repo)
        assets_oci.write_bytes(good_bytes)
        verified = multiarch.verify(assets_oci, COMMIT, VERSION, repo=self.repo)
        self.assertEqual(verified["commit"], COMMIT)
        self.assertEqual(verified["version"], VERSION)
        self.assertEqual(set(verified["manifests"]), {"linux/amd64", "linux/arm64"})

        # Partial sibling presence (only one Linux tarball beside the OCI archive) fails closed.
        (assets_dir / multiarch.candidate_tarball_name(VERSION, "linux-arm64")).unlink()
        with self.assertRaises(multiarch.release.CheckError):
            multiarch.verify(assets_oci, COMMIT, VERSION, repo=self.repo)

    def test_rehearsal_checks_the_same_amd64_image(self):
        source = self.root / "multi.oci.tar"
        source.write_bytes(self.build_oci_archive_bytes(self.repo))
        multiarch.verify(source, COMMIT, VERSION, repo=self.repo)
        target = self.root / "rehearsal.tar"
        multiarch.rehearsal_image(source, target)
        with tarfile.open(source) as archive:
            wrapper = json.load(archive.extractfile("index.json"))
            index = json.loads(multiarch.blob(archive, wrapper["manifests"][0]))
            amd64 = multiarch.platforms(index)["amd64"]
        full = multiarch.release.inspect_image_tar(source, manifest_desc=amd64)
        projected = multiarch.release.inspect_image_tar(target)
        self.assertLess(len(projected.pop("archiveEntries")), len(full.pop("archiveEntries")))
        self.assertEqual(full, projected)
        with self.assertRaises(FileExistsError):
            multiarch.rehearsal_image(source, target)

    def test_verify_rejects_layout_metadata_and_runtime_violations(self):
        out_dir = self.root / "negatives"
        out_dir.mkdir()

        def check_rejected(case_name: str, archive_bytes: bytes) -> None:
            with self.subTest(case=case_name):
                target = out_dir / f"{case_name}.oci.tar"
                target.write_bytes(archive_bytes)
                with self.assertRaises(multiarch.release.CheckError):
                    multiarch.verify(
                        target, COMMIT, VERSION, candidates=self.candidates_dir, repo=self.repo
                    )

        check_rejected(
            "attestation-manifest",
            self.build_oci_archive_bytes(
                self.repo,
                extra_index_manifests=[
                    {
                        "mediaType": multiarch.MANIFEST,
                        "digest": "sha256:" + "2" * 64,
                        "size": 2,
                        "platform": {"os": "unknown", "architecture": "unknown"},
                    }
                ],
            ),
        )
        check_rejected(
            "unreferenced-blob",
            self.build_oci_archive_bytes(
                self.repo,
                extra_archive_files={"blobs/sha256/" + "f" * 64: b"unreferenced"},
            ),
        )
        check_rejected(
            "bad-layout-version",
            self.build_oci_archive_bytes(self.repo, layout_version="2.0.0"),
        )
        check_rejected(
            "wrong-diff-ids",
            self.build_oci_archive_bytes(
                self.repo,
                config_overrides={"amd64": {"rootfs": {"diff_ids": ["sha256:" + "0" * 64, "sha256:" + "1" * 64]}}},
            ),
        )
        check_rejected(
            "missing-invariant-env",
            self.build_oci_archive_bytes(
                self.repo,
                config_overrides={"arm64": {"config": {"Env": ["PATH=/usr/bin"]}}},
            ),
        )
        check_rejected(
            "wrong-user",
            self.build_oci_archive_bytes(
                self.repo,
                config_overrides={"amd64": {"config": {"User": "0"}}},
            ),
        )
        check_rejected(
            "unexpected-cmd",
            self.build_oci_archive_bytes(
                self.repo,
                config_overrides={"amd64": {"config": {"Cmd": ["--help"]}}},
            ),
        )
        runtime = multiarch.parse_runtime_dockerfile(self.repo, VERSION)
        missing_title_labels = dict(runtime.labels)
        del missing_title_labels["org.opencontainers.image.title"]
        missing_title_labels[multiarch.release.OCI_REVISION_LABEL] = COMMIT
        check_rejected(
            "missing-dockerfile-label",
            self.build_oci_archive_bytes(
                self.repo,
                config_overrides={"amd64": {"config": {"Labels": missing_title_labels}}},
            ),
        )
        check_rejected(
            "writable-app-dir",
            self.build_oci_archive_bytes(
                self.repo,
                per_arch_layers={
                    "amd64": [self.base_layer_entries("amd64"), self.app_layer_entries("amd64", app_uid=1654)],
                    "arm64": [self.base_layer_entries("arm64"), self.app_layer_entries("arm64")],
                },
            ),
        )
        check_rejected(
            "wrong-binary-mode",
            self.build_oci_archive_bytes(
                self.repo,
                per_arch_layers={
                    "amd64": [self.base_layer_entries("amd64"), self.app_layer_entries("amd64", binary_mode=0o777)],
                    "arm64": [self.base_layer_entries("arm64"), self.app_layer_entries("arm64")],
                },
            ),
        )
        check_rejected(
            "missing-data-dir",
            self.build_oci_archive_bytes(
                self.repo,
                per_arch_layers={
                    "amd64": [self.base_layer_entries("amd64"), self.app_layer_entries("amd64", include_data=False)],
                    "arm64": [self.base_layer_entries("arm64"), self.app_layer_entries("arm64")],
                },
            ),
        )
        check_rejected(
            "populated-data-dir",
            self.build_oci_archive_bytes(
                self.repo,
                per_arch_layers={
                    "amd64": [
                        self.base_layer_entries("amd64"),
                        self.app_layer_entries(
                            "amd64",
                            extra_entries=[("data/broker.db", "file", 0o644, 1654, 1654, b"sqlite")],
                        ),
                    ],
                    "arm64": [self.base_layer_entries("arm64"), self.app_layer_entries("arm64")],
                },
            ),
        )
        check_rejected(
            "forbidden-shell-in-runtime",
            self.build_oci_archive_bytes(
                self.repo,
                per_arch_layers={
                    "amd64": [
                        self.base_layer_entries("amd64"),
                        self.app_layer_entries(
                            "amd64",
                            extra_entries=[("bin/sh", "file", 0o755, 0, 0, b"shell")],
                        ),
                    ],
                    "arm64": [self.base_layer_entries("arm64"), self.app_layer_entries("arm64")],
                },
            ),
        )
        check_rejected(
            "icu-library-in-invariant-runtime",
            self.build_oci_archive_bytes(
                self.repo,
                per_arch_layers={
                    "amd64": [self.base_layer_entries("amd64"), self.app_layer_entries("amd64")],
                    "arm64": [
                        self.base_layer_entries("arm64"),
                        self.app_layer_entries(
                            "arm64",
                            extra_entries=[("usr/lib/aarch64-linux-gnu/libicuuc.so.74", "file", 0o644, 0, 0, b"icu")],
                        ),
                    ],
                },
            ),
        )

    def test_cli_requires_candidates_for_build_and_cleans_partial_tar_on_buildx_error(self):
        staging = self.root / "cli-stage"
        with (
            patch.object(multiarch.release, "ROOT", self.repo),
            patch.object(multiarch.release, "repo_state", return_value=(COMMIT, "2" * 40, True)),
            patch.object(multiarch.release, "read_versions", return_value=(VERSION, VERSION, VERSION, VERSION)),
        ):
            with self.assertRaisesRegex(multiarch.release.CheckError, "Candidate Linux tarballs are required"):
                multiarch.main(["build", str(staging)])
            self.assertFalse(staging.exists())

            with self.assertRaisesRegex(multiarch.release.CheckError, "both --linux-x64 and --linux-arm64"):
                multiarch.main(["build", str(staging), "--linux-x64", "a.tar.gz"])

            with self.assertRaisesRegex(multiarch.release.CheckError, "not both"):
                multiarch.main(
                    [
                        "build",
                        str(staging),
                        "--candidates",
                        str(self.candidates_dir),
                        "--linux-x64",
                        "a.tar.gz",
                    ]
                )

            def fail_buildx(command, *, cwd, stdout, check):
                stdout.write(b"partial-corrupt-tar")
                raise subprocess.CalledProcessError(1, command)

            with patch.object(multiarch.subprocess, "run", side_effect=fail_buildx):
                with self.assertRaisesRegex(multiarch.release.CheckError, "assembly failed"):
                    multiarch.main(["build", str(staging), "--candidates", str(self.candidates_dir)])
            self.assertFalse((staging / f"servicebus-lite-{VERSION}.multi.oci.tar").exists())
            self.assertFalse((staging / "multiarch.json").exists())

            ok_stage = self.root / "cli-ok"
            archive_bytes = self.build_oci_archive_bytes(self.repo)

            def succeed_buildx(command, *, cwd, stdout, check):
                stdout.write(archive_bytes)

            with patch.object(multiarch.subprocess, "run", side_effect=succeed_buildx):
                with patch("builtins.print"):
                    multiarch.main(["build", str(ok_stage), "--candidates", str(self.candidates_dir)])
                    multiarch.main(["verify", str(ok_stage), "--candidates", str(self.candidates_dir)])
                    multiarch.main(["verify", str(ok_stage)])


@unittest.skipUnless(
    os.environ.get("SBL_MULTIARCH_TEST_REAL_BUILDX") == "1",
    "Set SBL_MULTIARCH_TEST_REAL_BUILDX=1 to run real Buildx OCI assembly against the pinned runtime base",
)
class RealBuildxAssemblyTests(MultiarchFixtureMixin, unittest.TestCase):
    def test_real_buildx_assembles_pinned_multiarch_oci_index_without_emulation(self):
        base_tmp = Path("/tmp/opencode") if Path("/tmp/opencode").is_dir() else None
        with tempfile.TemporaryDirectory(prefix="sbl-multiarch-real-", dir=base_tmp) as tmp:
            root = Path(tmp)
            repo, candidates_dir = self.init_repo_and_candidates(root, version="0.1.0")
            # Copy actual repository notices so real root repo notices are exercised.
            self.license_bytes = (multiarch.release.ROOT / "LICENSE").read_bytes()
            self.notices_bytes = (multiarch.release.ROOT / "THIRD-PARTY-NOTICES.md").read_bytes()
            (repo / "LICENSE").write_bytes(self.license_bytes)
            (repo / "THIRD-PARTY-NOTICES.md").write_bytes(self.notices_bytes)
            for arch, rid in multiarch.RIDS.items():
                self.write_candidate_artifact(
                    candidates_dir / f"candidate-{rid}",
                    rid=rid,
                    version="0.1.0",
                    broker=self.broker_bytes[arch],
                    sqlite=self.sqlite_bytes[arch],
                )

            staging = root / "multi"
            result = multiarch.build(staging, candidates_dir, COMMIT, "0.1.0", repo=repo)
            tar_path = staging / "servicebus-lite-0.1.0.multi.oci.tar"
            report_path = staging / "multiarch.json"
            self.assertTrue(tar_path.is_file())
            self.assertTrue(report_path.is_file())
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8")), result)
            self.assertEqual(
                multiarch.verify(tar_path, COMMIT, "0.1.0", candidates=candidates_dir, repo=repo),
                result,
            )


if __name__ == "__main__":
    unittest.main()
