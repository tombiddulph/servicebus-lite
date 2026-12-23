#!/usr/bin/env bash
set -Eeuo pipefail

# Strict Native AOT publish, artifact validation and external driver launch.
# Works inside sbl-aot-sdk:local (publish/negative checks) and native Linux
# runners (publish + launch) without Docker or host-only helpers.

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
expected_sdk=11.0.101
default_project="$repo_root/src/ServiceBusLite.Native/ServiceBusLite.Native.csproj"
default_driver="$repo_root/tests/native/driver.cs"
default_executable=ServiceBusLite.Native

usage() {
  cat <<'EOF'
Usage:
  native-aot.sh prebuild [--output DIR]
  native-aot.sh publish [--project PATH] [--rid RID] [--output DIR]
  native-aot.sh launch --foundation /absolute/path/ServiceBusLite.Native [--driver PATH]
  native-aot.sh gate [--project PATH] [--rid RID] [--output DIR] [--driver PATH]

prebuild:
  Prebuilds frequently reused .NET 11 file-based probes (guard, driver,
  interop, management, payload, archive) once into DIR/<probe>/<probe>.dll.

publish:
  Strictly publishes the Native AOT project with compiler, analyzer and ILC
  warnings as errors, rejects trim warning collapsing, and validates the ELF
  executable and libe_sqlite3.so for the native host architecture. No launch.

launch:
  Validates the published directory and invokes the reusable external driver
  (.cs file-based source, prebuilt .dll, or executable):
    dotnet run --file tests/native/driver.cs -c Release -- --foundation /absolute/path/to/ServiceBusLite.Native

gate:
  Runs publish followed by launch using the published executable.

Defaults:
  project    src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
  rid        linux-x64 or linux-arm64 for the native host
  output     Fresh temporary directory; explicit --output must not already exist
  driver     tests/native/driver.cs
EOF
}

fail() {
  echo "Native AOT: ERROR: $*" >&2
  exit 1
}

abs_path() {
  local value=$1
  case "$value" in
    /*) printf '%s\n' "$value" ;;
    *) printf '%s/%s\n' "$PWD" "$value" ;;
  esac
}

host_rid() {
  local os machine
  os=$(uname -s)
  machine=$(uname -m)
  [[ "$os" == "Linux" ]] || fail "native publish requires Linux, found $os"
  case "$machine" in
    x86_64|amd64) printf 'linux-x64\n' ;;
    aarch64|arm64) printf 'linux-arm64\n' ;;
    *) fail "unsupported native host architecture: $machine" ;;
  esac
}

rid_arch() {
  case "$1" in
    linux-x64) printf 'amd64\n' ;;
    linux-arm64) printf 'arm64\n' ;;
    *) fail "unsupported target RID $1 (expected linux-x64 or linux-arm64)" ;;
  esac
}

elf_machine() {
  local file=$1 bytes
  read -r -a bytes < <(od -An -tu1 -j 18 -N 2 "$file")
  local machine=$(( bytes[0] + bytes[1] * 256 ))
  case "$machine" in
    62) printf 'amd64\n' ;;
    183) printf 'arm64\n' ;;
    *) printf 'unknown(0x%x)\n' "$machine" ;;
  esac
}

validate_elf() {
  local file=$1 kind=$2 expected_arch=$3
  [[ -f "$file" ]] || fail "missing $kind: $file"
  local size
  size=$(wc -c < "$file" | tr -d ' ')
  (( size >= 20 )) || fail "$kind is too small to be an ELF file: $file"
  local magic
  magic=$(od -An -tx1 -N 4 "$file" | tr -d ' \n')
  [[ "$magic" == "7f454c46" ]] || fail "$kind is not an ELF file: $file"
  local header
  read -r -a header < <(od -An -tu1 -N 6 "$file")
  (( header[4] == 2 )) || fail "$kind is not 64-bit ELF: $file"
  (( header[5] == 1 )) || fail "$kind is not little-endian ELF: $file"
  read -r -a type_bytes < <(od -An -tu1 -j 16 -N 2 "$file")
  local elf_type=$(( type_bytes[0] + type_bytes[1] * 256 ))
  case "$kind" in
    executable)
      [[ "$elf_type" == 2 || "$elf_type" == 3 ]] || fail "native executable has unexpected ELF type $elf_type: $file"
      [[ -x "$file" ]] || fail "native executable is not executable: $file"
      ;;
    libe_sqlite3)
      [[ "$elf_type" == 3 ]] || fail "libe_sqlite3.so is not an ELF shared object (type $elf_type): $file"
      ;;
    *) fail "unknown artifact kind $kind" ;;
  esac
  local arch
  arch=$(elf_machine "$file")
  [[ "$arch" == "$expected_arch" ]] || fail "$kind architecture is $arch, expected $expected_arch ($file)"
  printf '%s\n' "$arch"
}

validate_toolchain() {
  command -v dotnet >/dev/null 2>&1 || fail "dotnet is not installed"
  local sdk
  sdk=$(dotnet --version)
  [[ "$sdk" == "$expected_sdk" ]] || fail "SDK $expected_sdk is required, found $sdk"
  echo "Native AOT publish: sdk=$sdk host=$(uname -srm)"

  command -v clang >/dev/null 2>&1 || fail "clang is required (install clang)"
  local clang_version linker linker_version linker_path
  clang_version=$(clang --version | head -n 1)
  linker=$(clang -print-prog-name=ld)
  [[ -n "$linker" ]] || fail "clang could not resolve its native linker"
  if [[ "$linker" == */* ]]; then
    linker_path=$linker
    [[ -x "$linker_path" ]] || fail "native linker is missing: $linker_path"
  else
    linker_path=$(command -v "$linker") || fail "native linker is missing: $linker"
  fi
  linker_version=$("$linker_path" --version | head -n 1)

  local probe_dir
  probe_dir=$(mktemp -d "${TMPDIR:-/tmp}/sbl-native-zlib.XXXXXX")
  cat > "$probe_dir/probe.c" <<'EOF'
#include <stdio.h>
#include <zlib.h>
int main(void)
{
    const char *version = zlibVersion();
    if (version == NULL || version[0] == '\0')
    {
        return 1;
    }
    puts(version);
    return 0;
}
EOF
  if ! clang "$probe_dir/probe.c" -lz -o "$probe_dir/probe"; then
    rm -rf "$probe_dir"
    fail "zlib development files are required (install zlib1g-dev)"
  fi
  local zlib_version
  if ! zlib_version=$("$probe_dir/probe"); then
    rm -rf "$probe_dir"
    fail "native zlib link probe failed"
  fi
  rm -rf "$probe_dir"

  echo "Native AOT toolchain: clang=$clang_version; linker=$linker_path ($linker_version); zlib=$zlib_version"
}

prebuild_probes() {
  local output=$1
  command -v dotnet >/dev/null 2>&1 || fail "dotnet is not installed"
  local sdk
  sdk=$(dotnet --version)
  [[ "$sdk" == "$expected_sdk" ]] || fail "SDK $expected_sdk is required, found $sdk"

  if [[ -z "$output" ]]; then
    output=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/sbl-native-probes.XXXXXX")
  else
    mkdir -p -- "$(dirname -- "$output")"
    mkdir -- "$output" || fail "use a fresh output directory: $output"
  fi
  output=$(cd "$output" && pwd)

  local build_dir
  build_dir=$(mktemp -d "${TMPDIR:-/tmp}/sbl-native-probes-build.XXXXXX")
  local spec name rel_path source status=0
  for spec in \
    "guard:tests/architecture/guard.cs" \
    "driver:tests/native/driver.cs" \
    "interop:tests/native/interop.cs" \
    "management:tests/native/management.cs" \
    "payload:tests/native/payload.cs" \
    "archive:tests/native/archive.cs"
  do
    name=${spec%%:*}
    rel_path=${spec#*:}
    source="$repo_root/$rel_path"
    if [[ ! -f "$source" ]]; then
      rm -rf "$build_dir"
      fail "probe source not found: $source"
    fi
    dotnet build "$source" \
      -c Release \
      -o "$output/$name" \
      --artifacts-path "$build_dir/$name" \
      --disable-build-servers \
      -p:UseAppHost=false \
      -p:DebugType=None \
      -p:DebugSymbols=false \
      -p:TreatWarningsAsErrors=true \
      --nologo || status=$?
    if (( status != 0 )); then
      rm -rf "$build_dir"
      fail "prebuilding $name ($rel_path) failed with exit status $status"
    fi
    if [[ ! -s "$output/$name/$name.dll" ]]; then
      rm -rf "$build_dir"
      fail "prebuilt probe assembly missing: $output/$name/$name.dll"
    fi
    echo "Native AOT prebuild: $name=$output/$name/$name.dll"
  done
  rm -rf "$build_dir"
  echo "Native AOT prebuild complete: $output"
}

publish_project() {
  local project=$1 rid=$2 output=$3 executable_name=$4
  local host target_arch
  host=$(host_rid)
  target_arch=$(rid_arch "$rid")
  [[ "$rid" == "$host" ]] ||
    fail "target RID $rid does not match native host RID $host; emulated or cross builds are not native evidence"
  [[ -f "$project" ]] || fail "project not found: $project"
  validate_toolchain

  if [[ -z "$output" ]]; then
    output=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/sbl-native-$rid.XXXXXX")
  else
    mkdir -p -- "$(dirname -- "$output")"
    mkdir -- "$output" || fail "use a fresh output directory: $output"
  fi
  output=$(cd "$output" && pwd)
  local build_dir
  build_dir=$(mktemp -d "${TMPDIR:-/tmp}/sbl-native-build.XXXXXX")
  local publish_log="$build_dir/publish.log"
  echo "Native AOT publish: project=$project rid=$rid output=$output executable=$executable_name"
  echo "Native AOT strict settings: PublishAot=true PublishTrimmed=true SelfContained=true TreatWarningsAsErrors=true IlcTreatWarningsAsErrors=true TrimmerSingleWarn=false EnableTrimAnalyzer=true EnableAotAnalyzer=true -warnaserror"
  local status=0
  dotnet publish "$project" \
    -c Release \
    -r "$rid" \
    --self-contained true \
    --disable-build-servers \
    --output "$output" \
    --artifacts-path "$build_dir/artifacts" \
    -p:PublishAot=true \
    -p:PublishTrimmed=true \
    -p:TreatWarningsAsErrors=true \
    -p:IlcTreatWarningsAsErrors=true \
    -p:TrimmerSingleWarn=false \
    -p:EnableTrimAnalyzer=true \
    -p:EnableAotAnalyzer=true \
    -p:SuppressTrimAnalysisWarnings=false \
    -warnaserror \
    --nologo \
    >"$publish_log" 2>&1 || status=$?
  cat "$publish_log"
  if (( status != 0 )); then
    rm -rf "$build_dir"
    fail "strict Native AOT publish failed with exit status $status"
  fi
  if [[ ${SBL_VERIFY_NATIVE_NOTICES:-false} == true ]]; then
    python3 tools/release/generate_notices.py --check --rid "$rid" \
      --assets "$build_dir/artifacts/obj/ServiceBusLite.Native/project.assets.json" || {
      rm -rf "$build_dir"
      fail "native dependency notice verification failed"
    }
  fi
  rm -rf "$build_dir"

  validate_artifact "$output" "$executable_name" "$target_arch"
  PUBLISHED_EXECUTABLE="$output/$executable_name"
}

validate_artifact() {
  local output=$1 executable_name=$2 expected_arch=$3
  local executable="$output/$executable_name"
  local libe_sqlite3="$output/libe_sqlite3.so"
  [[ -d "$output" ]] || fail "published output directory is missing: $output"
  local exe_arch lib_arch
  exe_arch=$(validate_elf "$executable" executable "$expected_arch")
  lib_arch=$(validate_elf "$libe_sqlite3" libe_sqlite3 "$expected_arch")

  local managed
  managed=$(find "$output" -type f \( -name '*.dll' -o -name '*.runtimeconfig.json' -o -name '*.deps.json' \) -print -quit)
  [[ -z "$managed" ]] ||
    fail "published output is not a self-contained native artifact; found managed runtime file: $managed"

  local exe_bytes lib_bytes
  exe_bytes=$(wc -c < "$executable" | tr -d ' ')
  lib_bytes=$(wc -c < "$libe_sqlite3" | tr -d ' ')
  echo "Native AOT artifact: executable=$executable ($exe_bytes bytes, elf=$exe_arch)"
  echo "Native AOT artifact: libe_sqlite3=$libe_sqlite3 ($lib_bytes bytes, elf=$lib_arch)"
  echo "Native AOT artifact: self-contained=yes (no managed runtime files)"
}

launch_driver() {
  local foundation=$1 driver=$2
  [[ "$foundation" == /* ]] || fail "foundation path must be absolute: $foundation"
  [[ -f "$foundation" ]] || fail "foundation executable not found: $foundation"
  local output
  output=$(cd "$(dirname "$foundation")" && pwd)
  foundation="$output/$(basename "$foundation")"
  local host target_arch
  host=$(host_rid)
  target_arch=$(rid_arch "$host")
  validate_artifact "$output" "$(basename "$foundation")" "$target_arch"

  [[ -f "$driver" ]] || fail "external driver not found: $driver (run launch/gate from the integration tree)"
  case "$driver" in
    *.cs)
      echo "Native AOT launch: dotnet run --file $driver -c Release -- --foundation $foundation"
      (
        cd "$repo_root"
        dotnet run --file "$driver" -c Release -- --foundation "$foundation"
      )
      ;;
    *.dll)
      echo "Native AOT launch: dotnet $driver --foundation $foundation"
      (
        cd "$repo_root"
        dotnet "$driver" --foundation "$foundation"
      )
      ;;
    *)
      [[ -x "$driver" ]] || fail "external driver must be a .cs file, .dll assembly, or executable: $driver"
      echo "Native AOT launch: $driver --foundation $foundation"
      (
        cd "$repo_root"
        "$driver" --foundation "$foundation"
      )
      ;;
  esac
}

command=${1:-}
if [[ -z "$command" ]]; then
  usage >&2
  exit 2
fi
shift
if [[ "$command" == "-h" || "$command" == "--help" || "$command" == "help" ]]; then
  usage
  exit 0
fi

project=$default_project
project_set=0
rid=""
output=""
executable_name=$default_executable
executable_set=0
driver=$default_driver
driver_set=0
foundation=""
mode=$command

while (( $# )); do
  case "$1" in
    --project)
      (( $# >= 2 )) || fail "--project requires a path"
      project=$(abs_path "$2")
      project_set=1
      shift 2
      ;;
    --rid)
      (( $# >= 2 )) || fail "--rid requires a value"
      rid=$2
      shift 2
      ;;
    --output)
      (( $# >= 2 )) || fail "--output requires a directory"
      output=$(abs_path "$2")
      shift 2
      ;;
    --executable-name)
      (( $# >= 2 )) || fail "--executable-name requires a value"
      executable_name=$2
      executable_set=1
      shift 2
      ;;
    --driver)
      (( $# >= 2 )) || fail "--driver requires a path"
      driver=$(abs_path "$2")
      driver_set=1
      shift 2
      ;;
    --foundation)
      (( $# >= 2 )) || fail "--foundation requires an absolute path"
      foundation=$(abs_path "$2")
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      fail "unknown argument: $1"
      ;;
  esac
done

case "$mode" in
  prebuild)
    (( project_set == 0 )) || fail "--project is not valid with prebuild"
    [[ -z "$rid" ]] || fail "--rid is not valid with prebuild"
    (( executable_set == 0 )) || fail "--executable-name is not valid with prebuild"
    (( driver_set == 0 )) || fail "--driver is not valid with prebuild"
    [[ -z "$foundation" ]] || fail "--foundation is only valid with launch"
    prebuild_probes "$output"
    ;;
  publish)
    [[ -z "$foundation" ]] || fail "--foundation is only valid with launch or gate"
    rid=${rid:-$(host_rid)}
    publish_project "$project" "$rid" "$output" "$executable_name"
    echo "Native AOT publish complete: $PUBLISHED_EXECUTABLE"
    ;;
  launch)
    [[ -n "$foundation" ]] || fail "launch requires --foundation /absolute/path/to/ServiceBusLite.Native"
    launch_driver "$foundation" "$driver"
    ;;
  gate)
    [[ -z "$foundation" ]] || fail "--foundation is only valid with launch or gate"
    rid=${rid:-$(host_rid)}
    publish_project "$project" "$rid" "$output" "$executable_name"
    launch_driver "$PUBLISHED_EXECUTABLE" "$driver"
    ;;
  *)
    usage >&2
    fail "unknown command: $mode"
    ;;
esac
