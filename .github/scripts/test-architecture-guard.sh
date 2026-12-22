#!/usr/bin/env bash
set -Eeuo pipefail

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
mkdir -p "$root/bin" "$root/build"

host_uname=$(uname -m)
case "$host_uname" in
  x86_64|amd64) host_arch=amd64; other_uname=aarch64; other_arch=arm64 ;;
  aarch64|arm64) host_arch=arm64; other_uname=x86_64; other_arch=amd64 ;;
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
  printf '%s|%s|%s\n' "${FAKE_IMAGE_PLATFORM:-linux/$HOST_ARCH}" "${FAKE_IMAGE_ID:-sha256:test}" "${FAKE_IMAGE_VERSION:-0.1.0-preview.1}"
  exit 0
fi
printf 'unexpected docker call: %s\n' "$*" >&2
exit 99
EOF
chmod +x "$root/bin/uname" "$root/bin/docker"

dotnet build tests/architecture/guard.cs -c Release -o "$root/guard" --artifacts-path "$root/build" -p:TreatWarningsAsErrors=true >/dev/null

run_guard() {
  PATH="$root/bin:$PATH" dotnet "$root/guard/guard.dll" "$@"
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

echo "Architecture guard checks passed."
