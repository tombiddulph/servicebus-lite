#!/usr/bin/env bash
# Tests for copy_image.sh using a mocked skopeo.
#
# Set SBL_COPY_TEST_REAL_SKOPEO, SBL_COPY_TEST_REAL_ARCHIVE and
# SBL_COPY_TEST_REAL_DIGEST to also run a real offline copy of the archive to a
# temporary local OCI layout directory with that skopeo binary.
set -Eeuo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
copy_script="$script_dir/copy_image.sh"

tmp=$(mktemp -d "${TMPDIR:-/tmp}/sbl-copy-image-test.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

mock_bin="$tmp/bin"
mock_log="$tmp/skopeo.log"
mock_state="$tmp/skopeo.state"
mkdir -p "$mock_bin"

# Create a tiny valid Buildx-style OCI archive and a tampered copy.
python3 - "$tmp" <<'PY'
import hashlib
import io
import json
import pathlib
import sys
import tarfile

base = pathlib.Path(sys.argv[1])
manifest_digest = "sha256:" + "1" * 64
index_bytes = json.dumps({
    "schemaVersion": 2,
    "mediaType": "application/vnd.oci.image.index.v1+json",
    "manifests": [{
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "digest": manifest_digest,
        "size": 2,
        "platform": {"os": "linux", "architecture": "amd64"},
    }],
}, separators=(",", ":")).encode("utf-8")
index_digest = "sha256:" + hashlib.sha256(index_bytes).hexdigest()
index_hex = index_digest.split(":", 1)[1]


def add_file(archive, name, data):
    info = tarfile.TarInfo(name)
    info.size = len(data)
    info.mode = 0o644
    archive.addfile(info, io.BytesIO(data))


def write_archive(path, blob_bytes):
    with tarfile.open(path, "w") as archive:
        add_file(archive, "oci-layout", b'{"imageLayoutVersion":"1.0.0"}')
        add_file(archive, "index.json", json.dumps({
            "schemaVersion": 2,
            "manifests": [{
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "digest": index_digest,
                "size": len(index_bytes),
                "annotations": {"org.opencontainers.image.ref.name": "0.1.0-preview.1"},
            }],
        }, separators=(",", ":")).encode("utf-8"))
        add_file(archive, f"blobs/sha256/{index_hex}", blob_bytes)


write_archive(base / "good.oci.tar", index_bytes)
write_archive(base / "tampered.oci.tar", index_bytes + b" ")
(base / "expected-digest").write_text(index_digest, encoding="utf-8")
(base / "remote-index.json").write_bytes(index_bytes)
(base / "empty.oci.tar").write_bytes(b"")
PY

archive="$tmp/good.oci.tar"
expected_digest=$(cat "$tmp/expected-digest")
remote_raw="$tmp/remote-index.json"
version="0.1.0-preview.1"
ghcr_ref="ghcr.io/tombiddulph/servicebus-lite"
dockerhub_ref="docker.io/tombiddulph/servicebus-lite"

cat >"$mock_bin/skopeo" <<'SH'
#!/usr/bin/env bash
set -Eeuo pipefail
printf '%s\n' "$*" >>"$MOCK_LOG"
mode=${MOCK_MODE:-missing}
if [[ "${1:-}" == "inspect" ]]; then
  count=0
  if [[ -f "$MOCK_STATE" ]]; then
    count=$(cat "$MOCK_STATE")
  fi
  count=$((count + 1))
  printf '%s' "$count" >"$MOCK_STATE"
  if ((count == 1)); then
    case "$mode" in
      exists|exists-mismatch)
        cat "$MOCK_RAW"
        exit 0
        ;;
      ambiguous)
        printf '%s\n' "${MOCK_ERROR:-dial tcp: connection refused}" >&2
        exit 1
        ;;
      *)
        printf '%s\n' 'time="test" level=fatal msg="reading manifest: manifest unknown"' >&2
        exit 1
        ;;
    esac
  fi
  case "$mode" in
    verify-mismatch|exists-mismatch)
      printf '%s\n' '{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}'
      exit 0
      ;;
    verify-error)
      printf '%s\n' 'registry read failed' >&2
      exit 1
      ;;
    *)
      cat "$MOCK_RAW"
      exit 0
      ;;
  esac
fi
if [[ "${1:-}" == "copy" ]]; then
  if [[ "$mode" == "copy-fail" ]]; then
    printf '%s\n' 'copy denied' >&2
    exit 1
  fi
  exit 0
fi
printf 'unexpected skopeo arguments: %s\n' "$*" >&2
exit 99
SH
chmod 755 "$mock_bin/skopeo"

MOCK_MODE=missing
MOCK_ERROR=""
rc=0
passed=0
out="$tmp/out"
err="$tmp/err"

fail_test() {
  printf 'FAIL: %s\n' "$1" >&2
  if [[ -f "$out" ]]; then
    printf '%s\n' '--- stdout ---' >&2
    sed -n '1,40p' "$out" >&2
  fi
  if [[ -f "$err" ]]; then
    printf '%s\n' '--- stderr ---' >&2
    sed -n '1,40p' "$err" >&2
  fi
  if [[ -f "$mock_log" ]]; then
    printf '%s\n' '--- mock skopeo log ---' >&2
    sed -n '1,40p' "$mock_log" >&2
  fi
  exit 1
}

pass_test() {
  passed=$((passed + 1))
  printf 'ok %d - %s\n' "$passed" "$1"
}

reset_mock() {
  MOCK_MODE=${1:-missing}
  MOCK_ERROR=${2:-}
  rm -f "$mock_log" "$mock_state"
  : >"$mock_log"
}

run_copy() {
  set +e
  PATH="$mock_bin:$PATH" \
    MOCK_LOG="$mock_log" \
    MOCK_STATE="$mock_state" \
    MOCK_RAW="$remote_raw" \
    MOCK_MODE="$MOCK_MODE" \
    MOCK_ERROR="$MOCK_ERROR" \
    "$copy_script" "$@" >"$out" 2>"$err"
  rc=$?
  set -e
}

assert_failure() {
  local name=$1
  if ((rc == 0)); then
    fail_test "$name: expected failure but command succeeded"
  fi
  pass_test "$name"
}

assert_success() {
  local name=$1
  if ((rc != 0)); then
    fail_test "$name: expected success but command exited $rc"
  fi
  pass_test "$name"
}

assert_contains() {
  local name=$1 file=$2 text=$3
  if ! grep -Fq -- "$text" "$file"; then
    fail_test "$name: expected '$text' in $file"
  fi
}

assert_log_line_count() {
  local name=$1 expected=$2
  local actual
  actual=$(wc -l <"$mock_log")
  if [[ "$actual" -ne "$expected" ]]; then
    fail_test "$name: expected $expected skopeo calls, got $actual"
  fi
}

assert_no_calls() {
  local name=$1
  if [[ -s "$mock_log" ]]; then
    fail_test "$name: skopeo was called before validation completed"
  fi
}

# Argument and input validation must never call skopeo.
reset_mock
run_copy
assert_failure "missing arguments rejected"
[[ $rc -eq 2 ]] || fail_test "usage exit code was $rc"
assert_no_calls "missing arguments rejected"

reset_mock
run_copy "$archive" invalid "$version" "$expected_digest"
assert_failure "unknown destination rejected"
assert_contains "unknown destination rejected" "$err" "unsupported destination"
assert_no_calls "unknown destination rejected"

long_version="1.2.3-$(printf 'a%.0s' {1..130})"
for bad_version in latest 1.2 1.2.3+build " 1.2.3" "1.2.3 " "$long_version"; do
  reset_mock
  run_copy "$archive" ghcr "$bad_version" "$expected_digest"
  assert_failure "invalid version '$bad_version' rejected"
  assert_no_calls "invalid version '$bad_version' rejected"
done

for bad_digest in abc sha256:abc "SHA256:${expected_digest#sha256:}" "sha256:${expected_digest#sha256:}0"; do
  reset_mock
  run_copy "$archive" ghcr "$version" "$bad_digest"
  assert_failure "invalid digest '$bad_digest' rejected"
  assert_no_calls "invalid digest '$bad_digest' rejected"
done

reset_mock
run_copy "$tmp/missing.tar" ghcr "$version" "$expected_digest"
assert_failure "missing archive rejected"
assert_no_calls "missing archive rejected"

reset_mock
run_copy "$tmp/empty.oci.tar" ghcr "$version" "$expected_digest"
assert_failure "empty archive rejected"
assert_no_calls "empty archive rejected"

ln -s "$archive" "$tmp/symlink.oci.tar"
reset_mock
run_copy "$tmp/symlink.oci.tar" ghcr "$version" "$expected_digest"
assert_failure "symlink archive rejected"
assert_no_calls "symlink archive rejected"

reset_mock
run_copy "$archive" ghcr "$version" "sha256:$(printf '0%.0s' {1..64})"
assert_failure "expected digest mismatch rejected"
assert_contains "expected digest mismatch rejected" "$err" "does not match expected"
assert_no_calls "expected digest mismatch rejected"

reset_mock
run_copy "$tmp/tampered.oci.tar" ghcr "$version" "$expected_digest"
assert_failure "tampered archive blob rejected"
assert_contains "tampered archive blob rejected" "$err" "size or digest mismatch"
assert_no_calls "tampered archive blob rejected"

printf '%s' 'not a tar archive' >"$tmp/corrupt.oci.tar"
reset_mock
run_copy "$tmp/corrupt.oci.tar" ghcr "$version" "$expected_digest"
assert_failure "corrupt archive rejected"
assert_no_calls "corrupt archive rejected"

# Successful promotion uses the fixed GHCR reference and checks before/after.
reset_mock missing
run_copy "$archive" ghcr "$version" "$expected_digest"
assert_success "ghcr promotion succeeds"
assert_log_line_count "ghcr promotion succeeds" 3
expected_inspect="inspect --raw docker://$ghcr_ref:$version"
expected_copy="copy --all --preserve-digests oci-archive:$archive docker://$ghcr_ref:$version"
[[ "$(sed -n '1p' "$mock_log")" == "$expected_inspect" ]] || fail_test "ghcr preflight arguments differ"
[[ "$(sed -n '2p' "$mock_log")" == "$expected_copy" ]] || fail_test "ghcr copy arguments differ"
[[ "$(sed -n '3p' "$mock_log")" == "$expected_inspect" ]] || fail_test "ghcr verify arguments differ"
assert_contains "ghcr promotion succeeds" "$out" "verified remote index digest $expected_digest"

# Successful promotion uses the fixed Docker Hub reference.
reset_mock missing
run_copy "$archive" dockerhub "$version" "$expected_digest"
assert_success "dockerhub promotion succeeds"
assert_log_line_count "dockerhub promotion succeeds" 3
expected_inspect="inspect --raw docker://$dockerhub_ref:$version"
expected_copy="copy --all --preserve-digests oci-archive:$archive docker://$dockerhub_ref:$version"
[[ "$(sed -n '1p' "$mock_log")" == "$expected_inspect" ]] || fail_test "dockerhub preflight arguments differ"
[[ "$(sed -n '2p' "$mock_log")" == "$expected_copy" ]] || fail_test "dockerhub copy arguments differ"
[[ "$(sed -n '3p' "$mock_log")" == "$expected_inspect" ]] || fail_test "dockerhub verify arguments differ"

# Existing tags are refused before copy.
reset_mock exists
run_copy "$archive" ghcr "$version" "$expected_digest"
assert_failure "existing tag refused"
assert_contains "existing tag refused" "$err" "already exists"
assert_log_line_count "existing tag refused" 1
[[ "$(sed -n '1p' "$mock_log")" == "inspect --raw docker://$ghcr_ref:$version" ]] || fail_test "existing tag lookup arguments differ"

reset_mock exists
RECOVERY=true run_copy "$archive" ghcr "$version" "$expected_digest"
assert_success "recover exact existing index"
assert_log_line_count "recover exact existing index" 2
assert_contains "recover exact existing index" "$out" "no copy required"

reset_mock exists-mismatch
RECOVERY=true run_copy "$archive" ghcr "$version" "$expected_digest"
assert_failure "recovery refuses mismatched index"
assert_log_line_count "recovery refuses mismatched index" 2
assert_contains "recovery refuses mismatched index" "$err" "existing index digest mismatch"

# Ambiguous lookup errors fail closed without copy.
for lookup_error in \
  "dial tcp: connection refused" \
  "unauthorized: authentication required" \
  "repository not found" \
  "received unexpected HTTP status: 502 Bad Gateway" \
  ""; do
  reset_mock ambiguous "$lookup_error"
  run_copy "$archive" ghcr "$version" "$expected_digest"
  assert_failure "ambiguous lookup rejected: ${lookup_error:-empty error}"
  assert_contains "ambiguous lookup rejected: ${lookup_error:-empty error}" "$err" "fail closed"
  assert_log_line_count "ambiguous lookup rejected: ${lookup_error:-empty error}" 1
done

# Copy failure stops before remote verification.
reset_mock copy-fail
run_copy "$archive" ghcr "$version" "$expected_digest"
assert_failure "copy failure rejected"
assert_log_line_count "copy failure rejected" 2
assert_contains "copy failure rejected" "$err" "skopeo copy failed"

# Post-upload verification failures are fatal.
reset_mock verify-mismatch
run_copy "$archive" ghcr "$version" "$expected_digest"
assert_failure "remote digest mismatch rejected"
assert_contains "remote digest mismatch rejected" "$err" "remote index digest mismatch"
assert_log_line_count "remote digest mismatch rejected" 3

reset_mock verify-error
run_copy "$archive" ghcr "$version" "$expected_digest"
assert_failure "remote inspect failure rejected"
assert_contains "remote inspect failure rejected" "$err" "could not verify remote index digest"
assert_log_line_count "remote inspect failure rejected" 3

# Optional real offline copy using an existing temporary skopeo binary.
if [[ -n "${SBL_COPY_TEST_REAL_SKOPEO:-}" ]]; then
  real_archive=${SBL_COPY_TEST_REAL_ARCHIVE:?SBL_COPY_TEST_REAL_ARCHIVE is required}
  real_digest=${SBL_COPY_TEST_REAL_DIGEST:?SBL_COPY_TEST_REAL_DIGEST is required}
  real_version=${SBL_COPY_TEST_REAL_VERSION:-0.1.0}
  real_bin="$tmp/realbin"
  real_oci="$tmp/oci-dir"
  real_state="$tmp/real.state"
  real_log="$tmp/real.log"
  mkdir -p "$real_bin"
  cat >"$real_bin/skopeo" <<'SH'
#!/usr/bin/env bash
set -Eeuo pipefail
real=${SBL_REAL_SKOPEO:?}
outdir=${SBL_REAL_OCI_DIR:?}
state=${SBL_REAL_STATE:?}
log=${SBL_REAL_LOG:?}
printf '%s\n' "$*" >>"$log"
if [[ "${1:-}" == "inspect" ]]; then
  if [[ ! -f "$state" ]]; then
    : >"$state"
    printf '%s\n' 'time="offline-test" level=fatal msg="reading manifest: manifest unknown"' >&2
    exit 1
  fi
  tag_ref=${@: -1}
  tag=${tag_ref##*:}
  exec "$real" inspect --raw "oci:$outdir:$tag"
fi
if [[ "${1:-}" == "copy" ]]; then
  args=("$@")
  last=$((${#args[@]} - 1))
  tag_ref=${args[$last]}
  tag=${tag_ref##*:}
  args[$last]="oci:$outdir:$tag"
  exec "$real" "${args[@]}"
fi
printf 'unexpected skopeo invocation: %s\n' "$*" >&2
exit 99
SH
  chmod 755 "$real_bin/skopeo"
  rm -f "$real_state" "$real_log"
  rm -rf "$real_oci"
  set +e
  env "PATH=$real_bin:$PATH" \
    "SBL_REAL_SKOPEO=$SBL_COPY_TEST_REAL_SKOPEO" \
    "SBL_REAL_OCI_DIR=$real_oci" \
    "SBL_REAL_STATE=$real_state" \
    "SBL_REAL_LOG=$real_log" \
    "$copy_script" "$real_archive" ghcr "$real_version" "$real_digest" >"$out" 2>"$err"
  rc=$?
  set -e
  assert_success "real offline copy preserves index digest"
  assert_contains "real offline copy preserves index digest" "$out" "$real_digest"
  [[ -f "$real_oci/index.json" ]] || fail_test "real offline copy did not produce an OCI layout"
  expected_inspect="inspect --raw docker://$ghcr_ref:$real_version"
  expected_copy="copy --all --preserve-digests oci-archive:$real_archive docker://$ghcr_ref:$real_version"
  [[ "$(sed -n '1p' "$real_log")" == "$expected_inspect" ]] || fail_test "real preflight arguments differ"
  [[ "$(sed -n '2p' "$real_log")" == "$expected_copy" ]] || fail_test "real copy arguments differ"
  [[ "$(sed -n '3p' "$real_log")" == "$expected_inspect" ]] || fail_test "real verify arguments differ"
fi

printf 'All %d copy_image.sh tests passed.\n' "$passed"
