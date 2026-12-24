"""Assemble or verify a multi-platform OCI archive from native Linux candidate tarballs."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import gzip
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile
import tempfile

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import private_rehearsal as release


INDEX = "application/vnd.oci.image.index.v1+json"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
CONFIG = "application/vnd.oci.image.config.v1+json"
LAYER_MEDIA_TYPES = frozenset(
    {
        "application/vnd.oci.image.layer.v1.tar+gzip",
        "application/vnd.oci.image.layer.v1.tar",
    }
)
RIDS = {"amd64": "linux-x64", "arm64": "linux-arm64"}
ARCH_BY_RID = {rid: arch for arch, rid in RIDS.items()}
ELF_MACHINES = {"amd64": 62, "arm64": 183}
EXPECTED_APP_FILES = frozenset(release.IMAGE_APP_FILES)
ARCH_SPECIFIC_APP_FILES = {
    "app/ServiceBusLite.Native",
    "app/libe_sqlite3.so",
}
ARCH_INDEPENDENT_APP_FILES = EXPECTED_APP_FILES - ARCH_SPECIFIC_APP_FILES
CANDIDATE_EXPECTED_MEMBERS = frozenset(
    {
        "LICENSE",
        "THIRD-PARTY-NOTICES.md",
        "README.txt",
        "ServiceBusLite.Native",
        "libe_sqlite3.so",
    }
)
REQUIRED_RUNTIME_LABELS = frozenset(
    {
        "org.opencontainers.image.title",
        "org.opencontainers.image.description",
        "org.opencontainers.image.licenses",
        "org.opencontainers.image.documentation",
        "org.opencontainers.image.source",
        "org.opencontainers.image.version",
    }
)
LABEL_PAIR_RE = re.compile(
    r'\s*(?P<key>[A-Za-z0-9_.-]+)=(?:"(?P<quoted>(?:\\.|[^"\\])*)"|(?P<bare>[^\s"\\]+))'
)
FROM_RE = re.compile(
    r"^FROM\s+(?:--platform=(?P<platform>\S+)\s+)?(?P<reference>\S+)(?:\s+AS\s+(?P<stage>[A-Za-z0-9_.-]+))?$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class FromStage:
    image: str
    digest: str
    stage: str
    platform: str

    @property
    def reference(self) -> str:
        return f"{self.image}@{self.digest}"


@dataclass(frozen=True)
class RuntimeDefinition:
    base_image: str
    base_digest: str
    labels: dict[str, str]
    workdir: str
    binary_chmod: str
    notice_chmod: str
    data_chown: str
    copy_order: tuple[str, ...]
    user: str
    ports: tuple[str, ...]
    entrypoint: tuple[str, ...]

    @property
    def base_reference(self) -> str:
        return f"{self.base_image}@{self.base_digest}"

    @property
    def data_uid_gid(self) -> tuple[int, int]:
        uid_text, gid_text = self.data_chown.split(":", 1)
        return int(uid_text), int(gid_text)


@dataclass(frozen=True)
class CandidatePayload:
    arch: str
    rid: str
    tarball_path: Path
    tarball_sha256: str
    broker_bytes: bytes
    broker_sha256: str
    sqlite_bytes: bytes
    sqlite_sha256: str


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
            or ("magic" in elf and elf.get("magic") != "7f454c46")
            or elf.get("class") != 2
            or elf.get("endian") != 1
            or elf.get("type") not in expected_types
            or elf.get("machine") != expected_machine
        ):
            diagnostics.append(f"{name} is not a linux/{arch} ELF payload: {elf!r}")
    return diagnostics


def validate_elf_bytes(data: bytes, arch: str, *, expected_types: set[int], label: str) -> None:
    expected_machine = ELF_MACHINES[arch]
    if len(data) < 20 or data[:4] != b"\x7fELF":
        raise release.CheckError(f"{label} is not an ELF binary")
    elf_class = data[4]
    elf_endian = data[5]
    elf_type = int.from_bytes(data[16:18], "little")
    elf_machine = int.from_bytes(data[18:20], "little")
    if (
        elf_class != 2
        or elf_endian != 1
        or elf_type not in expected_types
        or elf_machine != expected_machine
    ):
        raise release.CheckError(
            f"{label} is not a valid 64-bit little-endian linux/{arch} ELF "
            f"(class={elf_class}, endian={elf_endian}, type={elf_type}, machine={elf_machine})"
        )


def parse_dockerfile_instructions(text: str) -> list[str]:
    instructions: list[str] = []
    current: list[str] = []
    for raw_line in text.replace("\r\n", "\n").split("\n"):
        stripped = raw_line.strip()
        if not current:
            if not stripped or stripped.startswith("#"):
                continue
        else:
            if stripped.startswith("#"):
                continue
            if not stripped:
                instructions.append(" ".join(p for p in current if p))
                current = []
                continue
        if stripped.endswith("\\"):
            part = stripped[:-1].rstrip()
            current.append(part)
            continue
        current.append(stripped)
        instructions.append(" ".join(p for p in current if p))
        current = []
    if current:
        raise release.CheckError("Unterminated line continuation in Dockerfile")
    return instructions


def parse_from_instruction(instruction: str) -> FromStage:
    match = FROM_RE.fullmatch(instruction)
    if not match:
        raise release.CheckError(f"Invalid Dockerfile FROM instruction: {instruction}")
    reference = match.group("reference")
    if "@" not in reference:
        raise release.CheckError(f"Dockerfile FROM is not digest-pinned: {reference}")
    image, digest = reference.rsplit("@", 1)
    if not image or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise release.CheckError(f"Dockerfile FROM must use a full lowercase sha256 digest: {reference}")
    if image.endswith(":latest"):
        raise release.CheckError(f"Dockerfile FROM must not use :latest: {reference}")
    stage = (match.group("stage") or "").strip()
    platform = (match.group("platform") or "").strip()
    return FromStage(image=image, digest=digest, stage=stage, platform=platform)


def parse_label_body(body: str, target: dict[str, str]) -> None:
    position = 0
    matched_any = False
    while position < len(body):
        if body[position:].isspace():
            break
        match = LABEL_PAIR_RE.match(body, position)
        if not match:
            raise release.CheckError(f"Invalid LABEL instruction in Dockerfile: LABEL {body}")
        matched_any = True
        key = match.group("key")
        if key in target:
            raise release.CheckError(f"Duplicate Dockerfile label: {key}")
        if match.group("quoted") is not None:
            raw_val = match.group("quoted")
            value = re.sub(r'\\(["\\])', r"\1", raw_val)
        else:
            value = match.group("bare")
        if any(ch in value for ch in ("\r", "\n", "\x00")):
            raise release.CheckError(f"Dockerfile label {key} contains control characters")
        target[key] = value
        position = match.end()
    if not matched_any:
        raise release.CheckError("Empty LABEL instruction in Dockerfile")


def _normalize_chmod(value: str, expected_octal: int, context: str) -> str:
    if not re.fullmatch(r"0?[0-7]{3}", value) or int(value, 8) != expected_octal:
        raise release.CheckError(f"Unexpected --chmod={value!r} for {context} in Dockerfile")
    return f"{expected_octal:04o}"


def parse_runtime_dockerfile(repo: Path, version: str) -> RuntimeDefinition:
    dockerfile_path = Path(repo) / "Dockerfile"
    if not dockerfile_path.is_file() or dockerfile_path.is_symlink():
        raise release.CheckError(f"Missing repository Dockerfile: {dockerfile_path}")
    text = dockerfile_path.read_text(encoding="utf-8")
    instructions = parse_dockerfile_instructions(text)
    stages: list[tuple[int, FromStage]] = [
        (idx, parse_from_instruction(inst))
        for idx, inst in enumerate(instructions)
        if re.match(r"^FROM\s+", inst, re.IGNORECASE)
    ]
    if len(stages) != 2 or stages[0][1].stage.lower() != "build" or stages[1][1].stage.lower() != "runtime":
        raise release.CheckError("Dockerfile must declare pinned build and final runtime stages")

    runtime_index, runtime_from = stages[1]
    if runtime_from.platform not in ("", "$TARGETPLATFORM"):
        raise release.CheckError(
            f"Dockerfile runtime stage must remain multi-platform, got --platform={runtime_from.platform}"
        )
    if (
        not runtime_from.image.startswith("mcr.microsoft.com/dotnet/runtime-deps:")
        or "chiseled" not in runtime_from.image
    ):
        raise release.CheckError(
            f"Dockerfile runtime stage must use pinned chiseled runtime-deps, got {runtime_from.image}"
        )

    labels: dict[str, str] = {}
    current_user: str | None = None
    workdir: str | None = None
    binary_chmod: str | None = None
    notice_chmod: str | None = None
    data_chown: str | None = None
    copy_order: list[str] = []
    ports: list[str] = []
    entrypoint: tuple[str, ...] | None = None

    for inst in instructions[runtime_index + 1 :]:
        parts = inst.split(None, 1)
        keyword = parts[0].upper()
        rest = parts[1].strip() if len(parts) > 1 else ""

        if keyword == "ARG":
            if rest != "TARGETARCH":
                raise release.CheckError(f"Unsupported ARG in Dockerfile runtime stage: {inst}")
            continue

        if keyword == "LABEL":
            parse_label_body(rest, labels)
            continue

        if keyword == "USER":
            if not rest or any(ch.isspace() for ch in rest):
                raise release.CheckError(f"Invalid USER in Dockerfile runtime stage: {inst}")
            current_user = rest
            continue

        if keyword == "WORKDIR":
            if workdir is not None:
                raise release.CheckError("Duplicate WORKDIR in Dockerfile runtime stage")
            if current_user not in ("root", "0", "0:0"):
                raise release.CheckError("Dockerfile runtime stage must create WORKDIR /app as root")
            normalized = "/" + rest.strip("/") if rest.strip("/") else "/"
            if normalized != "/app":
                raise release.CheckError(f"Dockerfile runtime WORKDIR must be /app, got {rest!r}")
            workdir = "/app"
            continue

        if keyword == "COPY":
            if workdir != "/app":
                raise release.CheckError("Dockerfile runtime COPY must follow WORKDIR /app")
            if rest.startswith("["):
                raise release.CheckError(f"Unsupported JSON COPY syntax in Dockerfile runtime stage: {inst}")
            try:
                tokens = shlex.split(rest)
            except ValueError as error:
                raise release.CheckError(f"Invalid COPY instruction in Dockerfile runtime stage: {inst}") from error
            flags: dict[str, str] = {}
            paths: list[str] = []
            for token in tokens:
                if token.startswith("--") and not paths:
                    if "=" not in token:
                        raise release.CheckError(f"Unsupported COPY flag {token!r} in Dockerfile")
                    flag_name, flag_val = token[2:].split("=", 1)
                    if flag_name not in ("from", "chmod", "chown") or flag_name in flags or not flag_val:
                        raise release.CheckError(f"Unsupported or duplicate COPY flag {token!r} in Dockerfile")
                    flags[flag_name] = flag_val
                else:
                    paths.append(token)
            if len(paths) < 2:
                raise release.CheckError(f"Incomplete COPY instruction in Dockerfile: {inst}")
            sources, dest = paths[:-1], paths[-1]
            for src in sources:
                lower = src.lower()
                if any(lower.endswith(suffix) for suffix in release.IMAGE_FORBIDDEN_SUFFIXES):
                    raise release.CheckError(f"Dockerfile runtime stage copies forbidden payload: {src}")

            if sources == ["/app/publish/ServiceBusLite.Native", "/app/publish/libe_sqlite3.so"]:
                if (
                    "binaries" in copy_order
                    or flags.get("from") != "build"
                    or "chown" in flags
                    or current_user not in ("root", "0", "0:0")
                    or dest not in ("./", ".", "/app", "/app/")
                ):
                    raise release.CheckError(f"Invalid binary COPY in Dockerfile runtime stage: {inst}")
                binary_chmod = _normalize_chmod(flags.get("chmod", ""), 0o755, "native binaries")
                copy_order.append("binaries")
            elif sources == ["LICENSE", "THIRD-PARTY-NOTICES.md"]:
                if (
                    "notices" in copy_order
                    or "from" in flags
                    or "chown" in flags
                    or current_user not in ("root", "0", "0:0")
                    or dest not in ("./", ".", "/app", "/app/")
                ):
                    raise release.CheckError(f"Invalid notice COPY in Dockerfile runtime stage: {inst}")
                notice_chmod = _normalize_chmod(flags.get("chmod", ""), 0o644, "notice files")
                copy_order.append("notices")
            elif sources == ["/data/"] and dest == "/data/":
                if (
                    "data" in copy_order
                    or flags.get("from") != "build"
                    or flags.get("chown") != "1654:1654"
                    or ("chmod" in flags and _normalize_chmod(flags["chmod"], 0o755, "/data") != "0755")
                ):
                    raise release.CheckError(f"Invalid /data COPY in Dockerfile runtime stage: {inst}")
                data_chown = flags["chown"]
                copy_order.append("data")
            else:
                raise release.CheckError(f"Unexpected COPY in Dockerfile runtime stage: {inst}")
            continue

        if keyword == "EXPOSE":
            for raw_port in rest.split():
                port = raw_port[:-4] if raw_port.endswith("/tcp") else raw_port
                if not port.isdigit():
                    raise release.CheckError(f"Invalid EXPOSE port {raw_port!r} in Dockerfile")
                ports.append(port)
            continue

        if keyword == "ENTRYPOINT":
            if entrypoint is not None:
                raise release.CheckError("Duplicate ENTRYPOINT in Dockerfile runtime stage")
            try:
                parsed = json.loads(rest)
            except json.JSONDecodeError as error:
                raise release.CheckError(f"Dockerfile ENTRYPOINT must use JSON array form: {inst}") from error
            if parsed != ["/app/ServiceBusLite.Native"]:
                raise release.CheckError(
                    f"Dockerfile ENTRYPOINT must be ['/app/ServiceBusLite.Native'], got {parsed!r}"
                )
            entrypoint = tuple(parsed)
            continue

        raise release.CheckError(f"Unsupported instruction in Dockerfile runtime stage: {inst}")

    if (
        workdir != "/app"
        or binary_chmod is None
        or notice_chmod is None
        or data_chown is None
        or set(copy_order) != {"binaries", "notices", "data"}
    ):
        raise release.CheckError("Dockerfile runtime stage is missing required /app or /data layout steps")
    if current_user not in ("1654", "1654:1654"):
        raise release.CheckError(f"Dockerfile runtime stage must finish as USER 1654, got {current_user!r}")
    if set(ports) != {"5672", "5300"} or len(ports) != 2:
        raise release.CheckError(f"Dockerfile runtime stage must expose 5672 and 5300, got {ports!r}")
    if entrypoint != ("/app/ServiceBusLite.Native",):
        raise release.CheckError("Dockerfile runtime stage is missing ENTRYPOINT [\"/app/ServiceBusLite.Native\"]")

    if release.OCI_REVISION_LABEL in labels:
        raise release.CheckError("Dockerfile must not hardcode org.opencontainers.image.revision")
    missing_labels = sorted(REQUIRED_RUNTIME_LABELS - labels.keys())
    if missing_labels or any(not labels[k].strip() for k in REQUIRED_RUNTIME_LABELS):
        raise release.CheckError(f"Dockerfile runtime stage is missing required OCI labels: {missing_labels}")
    if labels.get("org.opencontainers.image.version") != version:
        raise release.CheckError(
            f"Dockerfile version label {labels.get('org.opencontainers.image.version')!r} != {version!r}"
        )
    if labels.get("org.opencontainers.image.source") != release.REPO_URL:
        raise release.CheckError("Dockerfile source label does not match repository URL")
    if labels.get(release.OCI_LICENSE_LABEL) != release.EXPECTED_LICENSE_SPDX:
        raise release.CheckError(f"Dockerfile license label must be {release.EXPECTED_LICENSE_SPDX!r}")

    return RuntimeDefinition(
        base_image=runtime_from.image,
        base_digest=runtime_from.digest,
        labels=dict(labels),
        workdir=workdir,
        binary_chmod=binary_chmod,
        notice_chmod=notice_chmod,
        data_chown=data_chown,
        copy_order=tuple(copy_order),
        user=current_user,
        ports=tuple(ports),
        entrypoint=entrypoint,
    )


def _quote_dockerfile_label(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def render_assembly_dockerfile(runtime: RuntimeDefinition) -> str:
    label_entries = [f"{key}={_quote_dockerfile_label(val)}" for key, val in runtime.labels.items()]
    label_block = "LABEL " + " \\\n      ".join(label_entries)
    copy_lines = {
        "binaries": (
            f"COPY --chmod={runtime.binary_chmod} "
            "${TARGETARCH}/ServiceBusLite.Native ${TARGETARCH}/libe_sqlite3.so ./"
        ),
        "notices": f"COPY --chmod={runtime.notice_chmod} LICENSE THIRD-PARTY-NOTICES.md ./",
        "data": f"COPY --chown={runtime.data_chown} data/ /data/",
    }
    lines = [
        f"FROM {runtime.base_reference} AS runtime",
        "ARG TARGETARCH",
        label_block,
        "USER root",
        f"WORKDIR {runtime.workdir}",
        *(copy_lines[item] for item in runtime.copy_order),
        f"USER {runtime.user}",
        f"EXPOSE {' '.join(runtime.ports)}",
        f"ENTRYPOINT {json.dumps(list(runtime.entrypoint))}",
    ]
    rendered = "\n".join(lines) + "\n"
    for inst in parse_dockerfile_instructions(rendered):
        if inst.split(None, 1)[0].upper() == "RUN":
            raise release.CheckError("Assembly Dockerfile must never contain RUN instructions")
    return rendered


def candidate_tarball_name(version: str, rid: str) -> str:
    return f"servicebus-lite-{version}-{rid}.tar.gz"


def _verify_sha256_sidecar(tarball: Path, sidecar: Path) -> str:
    if sidecar.is_symlink() or not sidecar.is_file():
        raise release.CheckError(f"Invalid candidate checksum sidecar: {sidecar}")
    digest = release.sha256_file(tarball)
    expected = f"{digest}  {tarball.name}\n"
    try:
        actual = sidecar.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise release.CheckError(f"Cannot read candidate checksum sidecar {sidecar}: {error}") from error
    if actual != expected:
        raise release.CheckError(f"Candidate checksum mismatch for {tarball.name}")
    return digest


def resolve_candidate_tarballs(candidates: Path | str | dict[str, Path | str], version: str) -> dict[str, Path]:
    if isinstance(candidates, dict):
        normalized: dict[str, Path] = {}
        for raw_key, raw_path in candidates.items():
            arch = ARCH_BY_RID.get(raw_key, raw_key)
            if arch not in RIDS or arch in normalized:
                raise release.CheckError(f"Unexpected or duplicate candidate architecture key: {raw_key!r}")
            normalized[arch] = Path(raw_path)
        if normalized.keys() != RIDS.keys():
            raise release.CheckError("Both linux-x64 and linux-arm64 candidate tarballs are required")
        for arch, tarball in normalized.items():
            rid = RIDS[arch]
            expected_name = candidate_tarball_name(version, rid)
            if tarball.is_symlink() or not tarball.is_file() or tarball.stat().st_size == 0:
                raise release.CheckError(f"Missing or invalid candidate tarball for {rid}: {tarball}")
            if tarball.name != expected_name:
                raise release.CheckError(
                    f"Candidate tarball for {rid} must be named {expected_name}, got {tarball.name}"
                )
            sidecar = Path(str(tarball) + ".sha256")
            if os.path.lexists(sidecar):
                _verify_sha256_sidecar(tarball, sidecar)
        return normalized

    base = Path(candidates)
    if base.is_symlink() or not base.is_dir():
        raise release.CheckError(f"Candidate path must be an existing non-symlink directory: {base}")

    artifact_dirs = {arch: base / f"candidate-{rid}" for arch, rid in RIDS.items()}
    if any(os.path.lexists(d) for d in artifact_dirs.values()) or any(
        entry.name.startswith("candidate-") for entry in base.iterdir()
    ):
        resolved: dict[str, Path] = {}
        for arch, rid in RIDS.items():
            directory = artifact_dirs[arch]
            if directory.is_symlink() or not directory.is_dir():
                raise release.CheckError(f"Missing candidate directory for {rid}: {directory}")
            name = candidate_tarball_name(version, rid)
            sidecar_name = name + ".sha256"
            entries = list(directory.iterdir())
            if (
                {p.name for p in entries} != {name, sidecar_name}
                or any(p.is_symlink() or not p.is_file() for p in entries)
            ):
                raise release.CheckError(f"Missing or altered runner output for {rid} in {directory}")
            tarball = directory / name
            _verify_sha256_sidecar(tarball, directory / sidecar_name)
            resolved[arch] = tarball
        return resolved

    flat_paths = {arch: base / candidate_tarball_name(version, rid) for arch, rid in RIDS.items()}
    return resolve_candidate_tarballs(flat_paths, version)


def read_candidate_tarball(tar_path: Path, arch: str, version: str, repo: Path) -> CandidatePayload:
    rid = RIDS[arch]
    if tar_path.is_symlink() or not tar_path.is_file() or tar_path.stat().st_size == 0:
        raise release.CheckError(f"Candidate tarball for {rid} must be a non-empty regular file: {tar_path}")
    try:
        with tarfile.open(tar_path, "r:gz") as archive:
            members = archive.getmembers()
            names = [m.name for m in members]
            if (
                len(names) != len(CANDIDATE_EXPECTED_MEMBERS)
                or len(names) != len(set(names))
                or set(names) != CANDIDATE_EXPECTED_MEMBERS
                or any(not m.isfile() or m.issym() or m.islnk() or m.size <= 0 for m in members)
                or not (archive.getmember("ServiceBusLite.Native").mode & 0o100)
            ):
                raise release.CheckError(f"Invalid Linux candidate tarball payload: {tar_path}")
            extracted: dict[str, bytes] = {}
            for member in members:
                stream = archive.extractfile(member)
                if stream is None:
                    raise release.CheckError(f"Cannot extract {member.name} from {tar_path}")
                data = stream.read()
                if len(data) != member.size:
                    raise release.CheckError(f"Truncated member {member.name} in {tar_path}")
                extracted[member.name] = data
    except (OSError, EOFError, tarfile.TarError) as error:
        raise release.CheckError(f"Cannot read candidate tarball {tar_path}: {error}") from error

    readme_lines = extracted["README.txt"].splitlines()
    if not readme_lines or readme_lines[0] != f"Service Bus Lite {version} ({rid})".encode("utf-8"):
        raise release.CheckError(f"Wrong version or RID in candidate tarball {tar_path}")

    for notice in ("LICENSE", "THIRD-PARTY-NOTICES.md"):
        repo_notice = Path(repo) / notice
        if not repo_notice.is_file() or repo_notice.is_symlink():
            raise release.CheckError(f"Missing repository {notice}")
        if extracted[notice].replace(b"\r\n", b"\n") != repo_notice.read_bytes():
            raise release.CheckError(f"Candidate {notice} in {tar_path} does not match repository {notice}")

    broker_bytes = extracted["ServiceBusLite.Native"]
    sqlite_bytes = extracted["libe_sqlite3.so"]
    validate_elf_bytes(
        broker_bytes, arch, expected_types={2, 3}, label=f"{rid} candidate ServiceBusLite.Native"
    )
    validate_elf_bytes(
        sqlite_bytes, arch, expected_types={3}, label=f"{rid} candidate libe_sqlite3.so"
    )
    return CandidatePayload(
        arch=arch,
        rid=rid,
        tarball_path=tar_path,
        tarball_sha256=release.sha256_file(tar_path),
        broker_bytes=broker_bytes,
        broker_sha256=release.sha256_bytes(broker_bytes),
        sqlite_bytes=sqlite_bytes,
        sqlite_sha256=release.sha256_bytes(sqlite_bytes),
    )


def load_linux_candidates(
    candidates: Path | str | dict[str, Path | str] | dict[str, CandidatePayload],
    version: str,
    *,
    repo: Path = release.ROOT,
) -> dict[str, CandidatePayload]:
    if isinstance(candidates, dict) and candidates and all(
        isinstance(v, CandidatePayload) for v in candidates.values()
    ):
        if candidates.keys() != RIDS.keys():
            raise release.CheckError("Both amd64 and arm64 candidate payloads are required")
        return dict(candidates)  # type: ignore[arg-type]
    paths = resolve_candidate_tarballs(candidates, version)  # type: ignore[arg-type]
    return {arch: read_candidate_tarball(tar_path, arch, version, repo) for arch, tar_path in paths.items()}


def stage_assembly_context(
    context_dir: Path,
    runtime: RuntimeDefinition,
    candidates: dict[str, CandidatePayload],
    repo: Path,
) -> None:
    if candidates.keys() != RIDS.keys():
        raise release.CheckError("Both amd64 and arm64 candidate payloads are required")
    (context_dir / ".dockerignore").write_text("", encoding="utf-8")
    (context_dir / "Dockerfile").write_text(render_assembly_dockerfile(runtime), encoding="utf-8")
    for notice in ("LICENSE", "THIRD-PARTY-NOTICES.md"):
        source = Path(repo) / notice
        if not source.is_file() or source.is_symlink():
            raise release.CheckError(f"Missing repository {notice}")
        (context_dir / notice).write_bytes(source.read_bytes())
    (context_dir / "data").mkdir(mode=0o755)
    for arch, payload in candidates.items():
        arch_dir = context_dir / arch
        arch_dir.mkdir(mode=0o700)
        (arch_dir / "ServiceBusLite.Native").write_bytes(payload.broker_bytes)
        (arch_dir / "libe_sqlite3.so").write_bytes(payload.sqlite_bytes)

    expected_files = {
        ".dockerignore",
        "Dockerfile",
        "LICENSE",
        "THIRD-PARTY-NOTICES.md",
        "amd64/ServiceBusLite.Native",
        "amd64/libe_sqlite3.so",
        "arm64/ServiceBusLite.Native",
        "arm64/libe_sqlite3.so",
    }
    expected_dirs = {"amd64", "arm64", "data"}
    actual_files = set()
    actual_dirs = set()
    for item in context_dir.rglob("*"):
        rel = item.relative_to(context_dir).as_posix()
        if item.is_symlink():
            raise release.CheckError(f"Unexpected symlink in assembly context: {rel}")
        if item.is_dir():
            actual_dirs.add(rel)
        elif item.is_file():
            actual_files.add(rel)
        else:
            raise release.CheckError(f"Unexpected non-regular entry in assembly context: {rel}")
    if actual_files != expected_files or actual_dirs != expected_dirs:
        raise release.CheckError("Assembly context file inventory does not match expected runtime layout")


def platforms(index):
    if not isinstance(index, dict) or not isinstance(index.get("manifests"), list):
        raise release.CheckError("Invalid OCI image index manifests")
    images = {}
    for item in index["manifests"]:
        if not isinstance(item, dict) or not isinstance(item.get("platform"), dict):
            raise release.CheckError("Invalid OCI manifest descriptor in index")
        platform = item["platform"]
        arch = platform.get("architecture")
        if (
            item.get("mediaType") != MANIFEST
            or platform.get("os") != "linux"
            or arch not in RIDS
            or arch in images
        ):
            raise release.CheckError("Unexpected or duplicate image platform")
        images[arch] = item
    if images.keys() != RIDS.keys():
        raise release.CheckError("Both linux/amd64 and linux/arm64 are required")
    return images


def blob(archive, descriptor):
    if (
        not isinstance(descriptor, dict)
        or not isinstance(descriptor.get("digest"), str)
        or type(descriptor.get("size")) is not int
        or descriptor["size"] < 0
    ):
        raise release.CheckError("Invalid OCI blob descriptor")
    digest = descriptor["digest"]
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise release.CheckError("Invalid OCI digest")
    member_name = "blobs/sha256/" + digest[7:]
    try:
        stream = archive.extractfile(member_name)
    except KeyError as error:
        raise release.CheckError(f"Missing OCI blob: {digest}") from error
    if stream is None:
        raise release.CheckError(f"OCI blob is not a regular file: {digest}")
    data = stream.read()
    if len(data) != descriptor["size"] or release.sha256_bytes(data) != digest[7:]:
        raise release.CheckError(f"Blob size or digest mismatch: {digest}")
    return data


def _inspect_platform_layers(archive: tarfile.TarFile, layers: list[dict]) -> tuple[list[str], dict[str, dict], dict[str, bytes]]:
    diff_ids: list[str] = []
    merged_entries: dict[str, dict] = {}
    merged_bytes: dict[str, bytes] = {}
    retained_paths = {"etc/passwd", "etc/ssl/certs/ca-certificates.crt"}

    for layer in layers:
        media_type = layer.get("mediaType")
        if media_type not in LAYER_MEDIA_TYPES:
            raise release.CheckError(f"Unsupported OCI layer mediaType: {media_type!r}")
        raw = blob(archive, layer)
        if media_type.endswith("+gzip"):
            try:
                uncompressed = gzip.decompress(raw)
            except (OSError, EOFError) as error:
                raise release.CheckError(f"Corrupt gzip OCI layer {layer.get('digest')}: {error}") from error
        else:
            uncompressed = raw
        diff_ids.append("sha256:" + release.sha256_bytes(uncompressed))

        whiteouts: list[tuple[str, str]] = []
        layer_items: list[tuple[str, dict, bytes | None]] = []
        try:
            with tarfile.open(fileobj=io.BytesIO(uncompressed), mode="r:") as inner:
                for member in inner.getmembers():
                    raw_parts = member.name.replace("\\", "/").split("/")
                    if ".." in raw_parts:
                        raise release.CheckError(f"Unsafe path in OCI layer: {member.name!r}")
                    clean = release.normalize_archive_path(member.name)
                    if not clean:
                        continue
                    base = clean.rsplit("/", 1)[-1]
                    parent = clean.rsplit("/", 1)[0] if "/" in clean else ""
                    if base == ".wh..wh..opq":
                        whiteouts.append(("opaque", parent))
                        continue
                    if base.startswith(".wh."):
                        target = f"{parent}/{base[4:]}" if parent else base[4:]
                        whiteouts.append(("whiteout", target))
                        continue
                    meta = {
                        "mode": member.mode,
                        "uid": member.uid,
                        "gid": member.gid,
                        "size": member.size,
                    }
                    if member.isdir():
                        layer_items.append((clean, {"type": "directory", **meta}, None))
                    elif member.issym():
                        layer_items.append(
                            (clean, {"type": "symlink", "linkname": member.linkname, **meta}, None)
                        )
                    elif member.isfile() and not member.islnk():
                        content: bytes | None = None
                        if clean.startswith("app/") or clean in retained_paths:
                            stream = inner.extractfile(member)
                            if stream is None:
                                raise release.CheckError(f"Cannot read {clean} from OCI layer")
                            content = stream.read()
                            if len(content) != member.size:
                                raise release.CheckError(f"Truncated {clean} in OCI layer")
                        layer_items.append((clean, {"type": "file", **meta}, content))
                    else:
                        raise release.CheckError(f"Unsupported tar entry type for {clean} in OCI layer")
        except tarfile.TarError as error:
            raise release.CheckError(f"Invalid tar stream in OCI layer {layer.get('digest')}: {error}") from error

        for kind, target in whiteouts:
            if kind == "opaque":
                prefix = f"{target}/" if target else ""
                removed = [k for k in merged_entries if k.startswith(prefix)]
            else:
                removed = [k for k in merged_entries if k == target or k.startswith(f"{target}/")]
            for key in removed:
                del merged_entries[key]
                merged_bytes.pop(key, None)

        for clean, entry_meta, content in layer_items:
            if entry_meta["type"] != "directory":
                for key in [k for k in merged_entries if k.startswith(f"{clean}/")]:
                    del merged_entries[key]
                    merged_bytes.pop(key, None)
            merged_entries[clean] = entry_meta
            if content is not None:
                merged_bytes[clean] = content
            else:
                merged_bytes.pop(clean, None)

    return diff_ids, merged_entries, merged_bytes


def _verify_chiseled_runtime_filesystem(merged_entries: dict[str, dict], merged_bytes: dict[str, bytes], arch: str) -> None:
    ca_entry = merged_entries.get("etc/ssl/certs/ca-certificates.crt")
    ca_bytes = merged_bytes.get("etc/ssl/certs/ca-certificates.crt", b"")
    if not isinstance(ca_entry, dict) or ca_entry.get("type") != "file" or b"BEGIN CERTIFICATE" not in ca_bytes:
        raise release.CheckError(f"Missing or invalid CA certificate bundle for linux/{arch}")

    passwd_entry = merged_entries.get("etc/passwd")
    passwd_bytes = merged_bytes.get("etc/passwd", b"")
    if not isinstance(passwd_entry, dict) or passwd_entry.get("type") != "file" or b"app:x:1654:1654:" not in passwd_bytes:
        raise release.CheckError(f"Runtime UID 1654 entry is missing from /etc/passwd for linux/{arch}")

    regular_lib_names = {
        Path(path).name
        for path, meta in merged_entries.items()
        if meta.get("type") == "file"
        and meta.get("size", 0) > 0
        and (path.startswith("usr/lib/") or path.startswith("lib/"))
    }
    for required_lib in ("libc.so.6", "libssl.so.3", "libcrypto.so.3"):
        if required_lib not in regular_lib_names:
            raise release.CheckError(f"Missing required runtime library {required_lib} for linux/{arch}")
    if not any(name == "libz.so.1" or name.startswith("libz.so.1.") for name in regular_lib_names):
        raise release.CheckError(f"Missing required zlib runtime library for linux/{arch}")

    if any(Path(path).name.startswith("libicu") for path, meta in merged_entries.items() if meta.get("type") == "file"):
        raise release.CheckError(f"Unexpected ICU library in invariant image for linux/{arch}")
    if "usr/share/zoneinfo/Europe/London" in merged_entries:
        raise release.CheckError(f"Unexpected time-zone database in chiseled image for linux/{arch}")

    for path in merged_entries:
        if (
            path in release.IMAGE_FORBIDDEN_PATHS
            or path.startswith("usr/share/dotnet/")
            or any(path.lower().endswith(suffix) for suffix in release.IMAGE_FORBIDDEN_SUFFIXES)
        ):
            raise release.CheckError(f"Forbidden runtime payload {path} in linux/{arch}")


def verify(
    path: Path,
    commit: str,
    version: str,
    candidates: Path | str | dict[str, Path | str] | dict[str, CandidatePayload] | None = None,
    *,
    repo: Path = release.ROOT,
) -> dict:
    path = Path(path)
    repo = Path(repo)
    if path.is_symlink() or not path.is_file() or path.stat().st_size == 0:
        raise release.CheckError(f"OCI archive must be a non-empty regular file: {path}")
    if not release.COMMIT_RE.fullmatch(commit):
        raise release.CheckError(f"Invalid commit SHA: {commit!r}")
    if not release.VERSION_RE.fullmatch(version):
        raise release.CheckError(f"Invalid semantic version: {version!r}")

    runtime = parse_runtime_dockerfile(repo, version)

    loaded_candidates: dict[str, CandidatePayload] | None = None
    if candidates is not None:
        loaded_candidates = load_linux_candidates(candidates, version, repo=repo)
    else:
        sibling_tarballs = {
            arch: path.parent / candidate_tarball_name(version, rid)
            for arch, rid in RIDS.items()
        }
        if any(os.path.lexists(candidate) for candidate in sibling_tarballs.values()):
            loaded_candidates = load_linux_candidates(sibling_tarballs, version, repo=repo)

    platform_details: dict[str, tuple[dict, dict, list[str], dict[str, dict], dict[str, bytes]]] = {}
    try:
        with tarfile.open(path) as archive:
            members = archive.getmembers()
            names = [m.name for m in members]
            if (
                not members
                or len(names) != len(set(names))
                or any(
                    not (m.isdir() or m.isfile())
                    or m.issym()
                    or m.islnk()
                    or m.name.startswith("/")
                    or ".." in Path(m.name).parts
                    for m in members
                )
            ):
                raise release.CheckError("Unexpected OCI archive entries")

            if "oci-layout" not in names or "index.json" not in names:
                raise release.CheckError("Missing oci-layout or index.json in OCI archive")
            layout_member = archive.getmember("oci-layout")
            index_member = archive.getmember("index.json")
            if not layout_member.isfile() or not index_member.isfile():
                raise release.CheckError("oci-layout and index.json must be regular files")

            layout_json = json.loads(archive.extractfile(layout_member).read().decode("utf-8"))
            if not isinstance(layout_json, dict) or layout_json.get("imageLayoutVersion") != "1.0.0":
                raise release.CheckError("Unsupported OCI imageLayoutVersion")

            # Buildx wraps the distributable index in an OCI layout index.
            wrapper = json.loads(archive.extractfile(index_member).read().decode("utf-8"))
            if (
                not isinstance(wrapper, dict)
                or wrapper.get("schemaVersion") != 2
                or not isinstance(wrapper.get("manifests"), list)
                or len(wrapper["manifests"]) != 1
            ):
                raise release.CheckError("Expected a single top-level OCI index descriptor")
            root = wrapper["manifests"][0]
            if not isinstance(root, dict) or root.get("mediaType") != INDEX:
                raise release.CheckError("Expected a multi-platform image index")

            dist_index = json.loads(blob(archive, root).decode("utf-8"))
            if (
                not isinstance(dist_index, dict)
                or dist_index.get("schemaVersion") != 2
                or dist_index.get("mediaType") != INDEX
                or not isinstance(dist_index.get("manifests"), list)
            ):
                raise release.CheckError("Invalid distributable OCI image index")
            images = platforms(dist_index)

            referenced_files = {
                "oci-layout",
                "index.json",
                "blobs/sha256/" + root["digest"][7:],
            }
            for arch, descriptor in images.items():
                referenced_files.add("blobs/sha256/" + descriptor["digest"][7:])
                manifest = json.loads(blob(archive, descriptor).decode("utf-8"))
                if (
                    not isinstance(manifest, dict)
                    or manifest.get("schemaVersion") != 2
                    or manifest.get("mediaType") != MANIFEST
                ):
                    raise release.CheckError(f"Invalid OCI image manifest for linux/{arch}")
                config_desc = manifest.get("config")
                if not isinstance(config_desc, dict) or config_desc.get("mediaType") != CONFIG:
                    raise release.CheckError(f"Invalid OCI config descriptor for linux/{arch}")
                referenced_files.add("blobs/sha256/" + config_desc["digest"][7:])
                config_meta = json.loads(blob(archive, config_desc).decode("utf-8"))
                layers = manifest.get("layers")
                if not isinstance(layers, list) or not layers:
                    raise release.CheckError(f"Missing OCI layers for linux/{arch}")
                for layer in layers:
                    if not isinstance(layer, dict) or "digest" not in layer:
                        raise release.CheckError(f"Invalid OCI layer descriptor for linux/{arch}")
                diff_ids, merged_entries, merged_bytes = _inspect_platform_layers(archive, layers)
                for layer in layers:
                    referenced_files.add("blobs/sha256/" + layer["digest"][7:])
                platform_details[arch] = (descriptor, config_meta, diff_ids, merged_entries, merged_bytes)

            actual_regular_files = {m.name for m in members if m.isfile()}
            if actual_regular_files != referenced_files:
                raise release.CheckError("OCI archive contains unreferenced or unexpected files")
    except (OSError, tarfile.TarError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise release.CheckError(f"Invalid OCI archive {path}: {error}") from error

    expected_labels = {**runtime.labels, release.OCI_REVISION_LABEL: commit}
    expected_ports = {f"{port}/tcp" for port in runtime.ports}
    expected_binary_mode = int(runtime.binary_chmod, 8)
    expected_notice_mode = int(runtime.notice_chmod, 8)
    expected_data_uid_gid = runtime.data_uid_gid
    repo_notices = {
        f"app/{name}": (repo / name).read_bytes()
        for name in ("LICENSE", "THIRD-PARTY-NOTICES.md")
    }

    payload = None
    broker_payloads: dict[str, bytes] = {}
    for arch, (descriptor, config_meta, diff_ids, merged_entries, merged_bytes) in platform_details.items():
        inventory, errors = release.inspect_image(path, version, repo=repo, manifest_desc=descriptor)
        image = inventory["image"]
        if errors:
            raise release.CheckError("; ".join(errors))

        cfg = config_meta.get("config") if isinstance(config_meta, dict) else None
        rootfs = config_meta.get("rootfs") if isinstance(config_meta, dict) else None
        if not isinstance(cfg, dict) or not isinstance(rootfs, dict):
            raise release.CheckError(f"Malformed OCI config for linux/{arch}")
        if rootfs.get("type") != "layers" or rootfs.get("diff_ids") != diff_ids:
            raise release.CheckError(f"OCI rootfs diff_ids mismatch for linux/{arch}")

        working_dir = cfg.get("WorkingDir") or ""
        if isinstance(working_dir, str) and working_dir != "/":
            working_dir = working_dir.rstrip("/")
        env_entries = cfg.get("Env") or []
        has_invariant = isinstance(env_entries, list) and any(
            isinstance(item, str) and item.lower() == "dotnet_system_globalization_invariant=true"
            for item in env_entries
        )
        exposed_ports = set((cfg.get("ExposedPorts") or {}).keys())
        labels = cfg.get("Labels") or {}

        if (
            config_meta.get("os") != "linux"
            or config_meta.get("architecture") != arch
            or image["os"] != "linux"
            or image["architecture"] != arch
            or cfg.get("User") != runtime.user
            or working_dir != runtime.workdir
            or cfg.get("Entrypoint") != list(runtime.entrypoint)
            or cfg.get("Cmd") not in (None, [])
            or exposed_ports != expected_ports
            or not has_invariant
            or labels != expected_labels
        ):
            raise release.CheckError(f"Incorrect runtime configuration for {arch}")

        app_dir = merged_entries.get("app")
        if (
            not isinstance(app_dir, dict)
            or app_dir.get("type") != "directory"
            or app_dir.get("uid") != 0
            or app_dir.get("gid") != 0
            or (app_dir.get("mode", 0) & 0o022) != 0
        ):
            raise release.CheckError(f"/app must be a root-owned non-writable directory for linux/{arch}")

        actual_app_paths = {k for k in merged_entries if k.startswith("app/")}
        if actual_app_paths != EXPECTED_APP_FILES:
            raise release.CheckError(f"Unexpected /app entries for linux/{arch}: {sorted(actual_app_paths)}")

        for binary_path in ("app/ServiceBusLite.Native", "app/libe_sqlite3.so"):
            entry = merged_entries[binary_path]
            if (
                entry.get("type") != "file"
                or entry.get("uid") != 0
                or entry.get("gid") != 0
                or (entry.get("mode", 0) & 0o777) != expected_binary_mode
            ):
                raise release.CheckError(f"Incorrect ownership or mode on {binary_path} for linux/{arch}")

        for notice_path, expected_notice_bytes in repo_notices.items():
            entry = merged_entries[notice_path]
            if (
                entry.get("type") != "file"
                or entry.get("uid") != 0
                or entry.get("gid") != 0
                or (entry.get("mode", 0) & 0o777) != expected_notice_mode
                or merged_bytes.get(notice_path) != expected_notice_bytes
            ):
                raise release.CheckError(f"Incorrect mode, ownership or bytes on {notice_path} for linux/{arch}")

        data_dir = merged_entries.get("data")
        if (
            not isinstance(data_dir, dict)
            or data_dir.get("type") != "directory"
            or (data_dir.get("uid"), data_dir.get("gid")) != expected_data_uid_gid
            or (data_dir.get("mode", 0) & 0o200) == 0
            or any(k.startswith("data/") for k in merged_entries)
        ):
            raise release.CheckError(f"/data must be an empty directory owned and writable by {runtime.data_chown}")

        _verify_chiseled_runtime_filesystem(merged_entries, merged_bytes, arch)

        elf_errors = elf_payload_diagnostics(image, arch)
        if elf_errors:
            raise release.CheckError("; ".join(elf_errors))
        broker_bytes = merged_bytes["app/ServiceBusLite.Native"]
        sqlite_bytes = merged_bytes["app/libe_sqlite3.so"]
        validate_elf_bytes(
            broker_bytes, arch, expected_types={2, 3}, label=f"linux/{arch} app/ServiceBusLite.Native"
        )
        validate_elf_bytes(
            sqlite_bytes, arch, expected_types={3}, label=f"linux/{arch} app/libe_sqlite3.so"
        )
        broker_payloads[arch] = broker_bytes

        if loaded_candidates is not None:
            candidate = loaded_candidates[arch]
            if broker_bytes != candidate.broker_bytes:
                raise release.CheckError(
                    f"linux/{arch} app/ServiceBusLite.Native bytes differ from {candidate.rid} candidate tarball"
                )
            if sqlite_bytes != candidate.sqlite_bytes:
                raise release.CheckError(
                    f"linux/{arch} app/libe_sqlite3.so bytes differ from {candidate.rid} candidate tarball"
                )

        files = image["appFileHashes"]
        shared = architecture_independent_app_files(files)
        if (
            set(files) != EXPECTED_APP_FILES
            or set(shared) != ARCH_INDEPENDENT_APP_FILES
            or not ARCH_SPECIFIC_APP_FILES <= set(files)
            or (payload is not None and (payload[0] != frozenset(files) or payload[1] != shared))
        ):
            raise release.CheckError(f"Missing or inconsistent native application files for {arch}")
        payload = (frozenset(files), shared)

    if broker_payloads["amd64"] == broker_payloads["arm64"]:
        raise release.CheckError("linux/amd64 and linux/arm64 native executables must not be identical")

    return {
        "commit": commit,
        "version": version,
        "archiveSha256": release.sha256_file(path),
        "index": root["digest"],
        "manifests": {f"linux/{a}": d["digest"] for a, d in images.items()},
    }


def rehearsal_image(source: Path, target: Path) -> None:
    """Project the verified Buildx archive to a single-image OCI layout for offline checks."""
    with tarfile.open(source) as archive:
        wrapper = json.load(archive.extractfile("index.json"))
        index = json.loads(blob(archive, wrapper["manifests"][0]))
        descriptor = platforms(index)["amd64"]
        manifest = json.loads(blob(archive, descriptor))
        with tarfile.open(target, "x") as out:
            def write(name, payload):
                info = tarfile.TarInfo(name)
                info.size = len(payload)
                out.addfile(info, io.BytesIO(payload))

            write("oci-layout", archive.extractfile("oci-layout").read())
            write("index.json", json.dumps({"schemaVersion": 2, "manifests": [descriptor]}).encode())
            seen = set()
            for item in [descriptor, manifest["config"], *manifest["layers"]]:
                data = blob(archive, item)
                if item["digest"] not in seen:
                    write("blobs/sha256/" + item["digest"][7:], data)
                    seen.add(item["digest"])


def build(
    directory: Path,
    candidates: Path | str | dict[str, Path | str] | dict[str, CandidatePayload],
    commit: str,
    version: str,
    *,
    repo: Path = release.ROOT,
) -> dict:
    repo = Path(repo)
    directory = Path(directory).absolute()
    release.validate_new_staging_path(directory, repo)
    if not release.COMMIT_RE.fullmatch(commit):
        raise release.CheckError(f"Invalid commit SHA: {commit!r}")
    if not release.VERSION_RE.fullmatch(version):
        raise release.CheckError(f"Invalid semantic version: {version!r}")

    runtime = parse_runtime_dockerfile(repo, version)
    loaded_candidates = load_linux_candidates(candidates, version, repo=repo)

    os.umask(0o077)
    release.create_new_staging_dir(directory, repo)
    path = directory / f"servicebus-lite-{version}.multi.oci.tar"
    report = directory / "multiarch.json"

    with tempfile.TemporaryDirectory(prefix="sbl-multiarch-context-") as tmp_context:
        context_dir = Path(tmp_context)
        stage_assembly_context(context_dir, runtime, loaded_candidates, repo)
        try:
            with path.open("xb") as output:
                subprocess.run(
                    [
                        "docker",
                        "buildx",
                        "build",
                        "--platform",
                        "linux/amd64,linux/arm64",
                        "--provenance=false",
                        "--sbom=false",
                        "--output",
                        "type=oci,dest=-",
                        "--label",
                        f"{release.OCI_REVISION_LABEL}={commit}",
                        "--tag",
                        f"servicebus-lite:{version}",
                        str(context_dir),
                    ],
                    cwd=context_dir,
                    stdout=output,
                    check=True,
                )
        except (OSError, subprocess.CalledProcessError) as error:
            if path.exists():
                path.unlink()
            raise release.CheckError(f"Multi-platform OCI assembly failed: {error}") from error

    result = verify(path, commit, version, candidates=loaded_candidates, repo=repo)
    with report.open("x", encoding="utf-8") as output:
        json.dump(result, output, indent=2)
    return result


def _resolve_cli_candidates(args: argparse.Namespace) -> Path | dict[str, Path] | None:
    has_dir = args.candidates is not None
    has_x64 = args.linux_x64 is not None
    has_arm64 = args.linux_arm64 is not None
    if has_dir and (has_x64 or has_arm64):
        raise release.CheckError("Use either --candidates or --linux-x64 with --linux-arm64, not both")
    if has_x64 != has_arm64:
        raise release.CheckError("Provide both --linux-x64 and --linux-arm64 together")
    if has_dir:
        return args.candidates.absolute()
    if has_x64 and has_arm64:
        return {
            "linux-x64": args.linux_x64.absolute(),
            "linux-arm64": args.linux_arm64.absolute(),
        }
    return None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["build", "assemble", "verify"])
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--candidates",
        type=Path,
        help="Directory containing candidate-linux-x64 and candidate-linux-arm64 artifacts (or Linux tarballs)",
    )
    parser.add_argument("--linux-x64", type=Path, help="Path to servicebus-lite-<version>-linux-x64.tar.gz")
    parser.add_argument("--linux-arm64", type=Path, help="Path to servicebus-lite-<version>-linux-arm64.tar.gz")
    args = parser.parse_args(argv)

    commit, _, clean = release.repo_state(release.ROOT)
    versions = release.read_versions(release.ROOT)
    if not clean or len(set(versions)) != 1 or not release.VERSION_RE.fullmatch(versions[0]):
        raise release.CheckError("Use a clean checkout with matching versions")
    version = versions[0]
    directory = args.directory.absolute()
    candidates = _resolve_cli_candidates(args)

    if args.operation in ("build", "assemble"):
        if candidates is None:
            raise release.CheckError(
                "Candidate Linux tarballs are required; pass --candidates or --linux-x64 and --linux-arm64"
            )
        result = build(directory, candidates, commit, version, repo=release.ROOT)
    else:
        path = directory / f"servicebus-lite-{version}.multi.oci.tar"
        report = directory / "multiarch.json"
        result = verify(path, commit, version, candidates=candidates, repo=release.ROOT)
        if report.is_symlink() or not report.is_file():
            raise release.CheckError(f"Missing multi-platform report: {report}")
        if json.loads(report.read_text(encoding="utf-8")) != result:
            raise release.CheckError("Archive differs from recorded multi-platform build")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
