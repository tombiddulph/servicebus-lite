#!/usr/bin/env bash
# Manually copy a verified Buildx OCI archive to a fixed registry mirror.
#
# Credentials are supplied by the existing docker/login-action configuration
# (for example ~/.docker/config.json). This script never logs in, and it
# refuses to overwrite an existing tag or proceed when tag lookup is ambiguous.
set -Eeuo pipefail
umask 077

readonly GHCR_IMAGE="ghcr.io/tombiddulph/servicebus-lite"
readonly DOCKERHUB_IMAGE="docker.io/tombiddulph/servicebus-lite"

usage() {
  printf 'usage: %s <oci-tar> <ghcr|dockerhub> <version> <sha256:index-digest>\n' "${0##*/}" >&2
}

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

if (($# != 4)); then
  usage
  exit 2
fi

archive_path=$1
destination=$2
version=$3
expected_digest=$4

[[ -n "$archive_path" ]] || die "OCI archive path is empty"
if [[ "$archive_path" == *$'\n'* || "$archive_path" == *$'\r'* ]]; then
  die "OCI archive path contains control characters"
fi
if [[ -L "$archive_path" || ! -f "$archive_path" || ! -r "$archive_path" || ! -s "$archive_path" ]]; then
  die "OCI archive must be a readable non-empty regular file: $archive_path"
fi

case "$destination" in
  ghcr)
    image=$GHCR_IMAGE
    ;;
  dockerhub)
    image=$DOCKERHUB_IMAGE
    ;;
  *)
    die "unsupported destination '$destination' (expected ghcr or dockerhub)"
    ;;
esac

# Release policy uses exact semantic versions for the image tag and omits
# latest; build metadata is not used to distinguish published artifacts.
if (( ${#version} > 128 )) || [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$ ]]; then
  die "version must be an exact semantic version tag without build metadata"
fi
if [[ ! "$expected_digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  die "expected index digest must be lowercase sha256:<64 hex characters>"
fi

command -v skopeo >/dev/null 2>&1 || die "skopeo is required"
command -v python3 >/dev/null 2>&1 || die "python3 is required"
command -v sha256sum >/dev/null 2>&1 || die "sha256sum is required"
command -v cut >/dev/null 2>&1 || die "cut is required"

# Buildx writes a wrapper index whose single descriptor points to the
# distributable multi-platform index. Confirm that the verified digest pins the
# exact index bytes that will be handed to skopeo before contacting a registry.
python3 - "$archive_path" "$expected_digest" <<'PY'
import hashlib
import json
import sys
import tarfile

archive_path, expected = sys.argv[1:3]
hex_digest = expected.split(":", 1)[1]


def fail(message):
    print(f"error: {message}", file=sys.stderr)
    raise SystemExit(1)


def member(archive, name):
    try:
        return archive.getmember(name)
    except KeyError:
        fail(f"not a Buildx OCI archive with the expected index: missing {name}")


try:
    with tarfile.open(archive_path, mode="r:*") as archive:
        index_member = member(archive, "index.json")
        layout_member = member(archive, "oci-layout")
        if not index_member.isfile() or not layout_member.isfile():
            fail("invalid OCI archive entries")
        root = json.loads(archive.extractfile(index_member).read().decode("utf-8"))
        layout = json.loads(archive.extractfile(layout_member).read().decode("utf-8"))
        if layout.get("imageLayoutVersion") != "1.0.0":
            fail("unsupported OCI image layout version")
        if (root.get("schemaVersion") != 2
                or not isinstance(root.get("manifests"), list)
                or len(root["manifests"]) != 1):
            fail("expected a single Buildx OCI index descriptor")
        descriptor = root["manifests"][0]
        if not isinstance(descriptor, dict):
            fail("invalid OCI index descriptor")
        if descriptor.get("digest") != expected:
            fail(f"archive index digest {descriptor.get('digest')!r} does not match expected {expected}")
        if descriptor.get("mediaType") != "application/vnd.oci.image.index.v1+json":
            fail("archive does not contain an OCI image index")
        blob_member = member(archive, f"blobs/sha256/{hex_digest}")
        if not blob_member.isfile():
            fail("invalid OCI archive entries")
        blob = archive.extractfile(blob_member).read()
        if descriptor.get("size") != len(blob) or hashlib.sha256(blob).hexdigest() != hex_digest:
            fail("archive index blob size or digest mismatch")
        index = json.loads(blob.decode("utf-8"))
        if (index.get("schemaVersion") != 2
                or index.get("mediaType") != "application/vnd.oci.image.index.v1+json"
                or not isinstance(index.get("manifests"), list)
                or not index["manifests"]):
            fail("archive index is not a non-empty OCI image index")
        for entry in index["manifests"]:
            if (not isinstance(entry, dict)
                    or entry.get("mediaType") != "application/vnd.oci.image.manifest.v1+json"
                    or not isinstance(entry.get("digest"), str)
                    or not entry["digest"].startswith("sha256:")
                    or not isinstance(entry.get("platform"), dict)):
                fail("unexpected entry in OCI image index")
except SystemExit:
    raise
except (OSError, KeyError, tarfile.TarError, json.JSONDecodeError, UnicodeDecodeError) as error:
    fail(f"cannot read OCI archive: {error}")
PY

tag_ref="docker://${image}:${version}"

# Refuse an existing destination tag. Only the registry's explicit
# MANIFEST_UNKNOWN response proves absence; auth, network and other errors are
# ambiguous and must fail closed without calling copy.
lookup_status=0
lookup_output=$(skopeo inspect --raw "$tag_ref" 2>&1) || lookup_status=$?
if ((lookup_status == 0)); then
  if [[ "${RECOVERY:-false}" == true ]]; then
    # Hash the actual response bytes, including trailing newlines.
    remote_hex=$(skopeo inspect --raw "$tag_ref" | sha256sum | cut -d ' ' -f 1) ||
      die "cannot verify existing tag during recovery"
    [[ "sha256:$remote_hex" == "$expected_digest" ]] || die "existing index digest mismatch"
    printf 'Verified existing %s at %s; no copy required\n' "$tag_ref" "$expected_digest"
    exit 0
  fi
  die "destination tag already exists: $tag_ref"
fi

lookup_lower=${lookup_output,,}
case "$lookup_lower" in
  *"manifest unknown"* | *"manifest_unknown"* | *"no such manifest"*)
    printf 'Destination tag is absent; proceeding with manual promotion: %s\n' "$tag_ref" >&2
    ;;
  *)
    printf 'error: could not confirm destination tag is absent (fail closed): %s\n' "$tag_ref" >&2
    exit 1
    ;;
esac

printf 'Copying %s to %s with all platforms and preserved digests...\n' "$archive_path" "$tag_ref" >&2
if ! skopeo copy --all --preserve-digests "oci-archive:${archive_path}" "$tag_ref"; then
  die "skopeo copy failed for $tag_ref"
fi

# Hash the exact bytes returned for the remote tag; shell substitution cannot
# be used here because it strips trailing newlines.
verify_status=0
remote_hex=$(skopeo inspect --raw "$tag_ref" | sha256sum | cut -d ' ' -f 1) || verify_status=$?
if ((verify_status != 0)) || [[ ! "$remote_hex" =~ ^[0-9a-f]{64}$ ]]; then
  die "could not verify remote index digest after upload: $tag_ref"
fi
remote_digest="sha256:${remote_hex}"
if [[ "$remote_digest" != "$expected_digest" ]]; then
  die "remote index digest mismatch for $tag_ref: expected $expected_digest, got $remote_digest"
fi

printf 'Copied %s to %s and verified remote index digest %s\n' \
  "$archive_path" "$tag_ref" "$expected_digest"
