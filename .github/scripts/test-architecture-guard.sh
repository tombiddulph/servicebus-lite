#!/usr/bin/env bash
set -Eeuo pipefail

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
mkdir -p "$root/bin" "$root/build" "$root/fakebin"

host_uname=$(uname -m)
case "$host_uname" in
  x86_64|amd64) host_arch=amd64; host_machine=62; other_uname=aarch64; other_arch=arm64; other_machine=183 ;;
  aarch64|arm64) host_arch=arm64; host_machine=183; other_uname=x86_64; other_arch=amd64; other_machine=62 ;;
  *) echo "Unsupported host architecture: $host_uname"; exit 1 ;;
esac
export HOST_UNAME="$host_uname" HOST_ARCH="$host_arch"

cat > "$root/bin/uname" <<'EOF'
#!/usr/bin/env bash
case "${1:-}" in
  -s) printf '%s\n' "${FAKE_UNAME_S:-Linux}" ;;
  -m) printf '%s\n' "${FAKE_UNAME_M:-$HOST_UNAME}" ;;
  *) printf 'unexpected uname call: %s\n' "$*" >&2; exit 99 ;;
esac
EOF
cat > "$root/bin/docker" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == version ]]; then
  printf '%s|%s|%s\n' "${FAKE_DOCKER_CLIENT:-29.10.2}" "${FAKE_DOCKER_SERVER:-29.10.2}" "${FAKE_DOCKER_PLATFORM:-linux/$HOST_ARCH}"
  exit 0
fi
if [[ "${1:-}" == image && "${2:-}" == inspect ]]; then
  printf '%s|%s|%s\n' "${FAKE_IMAGE_PLATFORM:-linux/$HOST_ARCH}" "${FAKE_IMAGE_ID:-sha256:test}" "${FAKE_IMAGE_VERSION:-0.1.0-preview.2}"
  exit 0
fi
printf 'unexpected docker call: %s\n' "$*" >&2
exit 99
EOF
cat > "$root/fakebin/ld" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "--version" ]]; then
  printf 'GNU ld (fake) 1.0\n'
  exit 0
fi
exit 1
EOF
cat > "$root/fakebin/clang" <<'EOF'
#!/usr/bin/env bash
self_dir=$(cd "$(dirname "$0")" && pwd)
if [[ "${1:-}" == "--version" ]]; then
  printf 'clang version fake-clang\n'
  exit 0
fi
if [[ "${1:-}" == "-print-prog-name=ld" ]]; then
  printf '%s\n' "$self_dir/ld"
  exit 0
fi
out=
while (( $# )); do
  if [[ "$1" == "-o" ]]; then
    out=${2:-}
    shift 2 || true
  else
    shift
  fi
done
[[ -n "$out" ]] || exit 1
cat > "$out" <<'PROBE'
#!/usr/bin/env bash
printf '1.3.fake-zlib\n'
PROBE
chmod +x "$out"
EOF
chmod +x "$root/bin/uname" "$root/bin/docker" "$root/fakebin/clang" "$root/fakebin/ld"

dotnet build tests/architecture/guard.cs -c Release -o "$root/guard" --artifacts-path "$root/build" -p:TreatWarningsAsErrors=true >/dev/null

run_guard() {
  PATH="$root/fakebin:$root/bin:$PATH" dotnet "$root/guard/guard.dll" "$@"
}

expect_ok() {
  local name="$1" pattern="$2"
  shift 2
  local output
  if ! output=$(run_guard "$@" 2>&1); then
    echo "$name failed unexpectedly:"
    echo "$output"
    exit 1
  fi
  grep -Eq "$pattern" <<<"$output" || { echo "$name missing $pattern:"; echo "$output"; exit 1; }
}

expect_fail() {
  local name="$1" pattern="$2"
  shift 2
  local output
  if output=$(run_guard "$@" 2>&1); then
    echo "$name passed unexpectedly:"
    echo "$output"
    exit 1
  fi
  grep -Eq "$pattern" <<<"$output" || { echo "$name missing $pattern:"; echo "$output"; exit 1; }
}

write_elf() {
  local path=$1 type=$2 machine=$3
  {
    printf '\177ELF\002\001\001\000\000\000\000\000\000\000\000\000'
    printf "\\$(printf '%03o' "$type")\\000\\$(printf '%03o' "$machine")\\000"
  } > "$path"
}

make_publish() {
  local directory=$1 executable_machine=$2 sqlite_machine=$3
  mkdir -p "$directory"
  write_elf "$directory/ServiceBusLite.Native" 3 "$executable_machine"
  chmod +x "$directory/ServiceBusLite.Native"
  write_elf "$directory/libe_sqlite3.so" 3 "$sqlite_machine"
}

expect_ok "native image" 'emulation=none, native=yes, required='$host_arch \
  --image smoke:test --require-arch "$host_arch"
expect_ok "sqlite evidence" 'sqlite=[0-9]+\.[0-9]+\.[0-9]+ \(Microsoft.Data.Sqlite [0-9]+\.[0-9]+\.[0-9]+\)' \
  --no-docker
expect_ok "no-docker skips docker" 'native=yes' --no-docker
expect_fail "required architecture mismatch" "required native architecture $other_arch, found $host_arch" \
  --no-docker --require-arch "$other_arch"
FAKE_IMAGE_PLATFORM="linux/$other_arch" \
  expect_fail "emulated image" "REFUSED image linux/$other_arch differs from host linux/$host_arch" \
  --image emulated
FAKE_DOCKER_PLATFORM="linux/$other_arch" \
  expect_fail "emulated daemon" "REFUSED Docker daemon linux/$other_arch differs from host linux/$host_arch"
FAKE_UNAME_M="$other_uname" \
  expect_fail "emulated process" "REFUSED host linux/$other_arch differs from .NET process $host_arch"

output=$(FAKE_DOCKER_PLATFORM="linux/$other_arch" run_guard --no-docker 2>&1)
grep -q 'emulation=none, native=yes' <<<"$output" || { echo "no-docker still called docker:"; echo "$output"; exit 1; }
! grep -q 'docker=' <<<"$output" || { echo "no-docker reported docker:"; echo "$output"; exit 1; }

make_publish "$root/publish-ok" "$host_machine" "$host_machine"
expect_ok "native publish" "native-publish=.* executable=$host_arch, libe_sqlite3=$host_arch, self-contained=yes" \
  --no-docker --native-publish "$root/publish-ok"

make_publish "$root/publish-wrong-exe" "$other_machine" "$host_machine"
expect_fail "native executable architecture mismatch" \
  "native executable ServiceBusLite.Native is $other_arch, expected $host_arch" \
  --no-docker --native-publish "$root/publish-wrong-exe"

make_publish "$root/publish-wrong-lib" "$host_machine" "$other_machine"
expect_fail "libe_sqlite3 architecture mismatch" \
  "libe_sqlite3.so is $other_arch, expected $host_arch" \
  --no-docker --native-publish "$root/publish-wrong-lib"

make_publish "$root/publish-missing-lib" "$host_machine" "$host_machine"
rm "$root/publish-missing-lib/libe_sqlite3.so"
expect_fail "missing libe_sqlite3" "libe_sqlite3.so is unavailable" \
  --no-docker --native-publish "$root/publish-missing-lib"

make_publish "$root/publish-managed" "$host_machine" "$host_machine"
touch "$root/publish-managed/ServiceBusLite.Native.runtimeconfig.json"
expect_fail "managed runtime artifact" \
  "native publish contains managed runtime artefact ServiceBusLite.Native.runtimeconfig.json" \
  --no-docker --native-publish "$root/publish-managed"

expect_ok "native toolchain" \
  'toolchain=clang clang version fake-clang; linker .*/ld \(GNU ld \(fake\) 1\.0\); zlib 1\.3\.fake-zlib' \
  --no-docker --require-toolchain

echo "Architecture guard checks passed."
