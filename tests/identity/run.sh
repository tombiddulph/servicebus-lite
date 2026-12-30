#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

stage_probe() {
  local dir=$1
  shift
  local publish=(-c Release -warnaserror)
  if [[ ${1:-} == --no-build ]]; then
    publish+=(--no-build)
  elif (( $# > 0 )); then
    exit 2
  fi
  dotnet publish src/ServiceBusLite.Native "${publish[@]}" -p:PublishAot=false -o "$dir/broker"
  dotnet publish tests/identity "${publish[@]}" -o "$dir/client"
  cp tests/identity/probe.sh "$dir/"
  (
    cd "$dir"
    umask 077
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -sha256 \
      -subj '/CN=127.0.0.1' -addext 'subjectAltName=IP:127.0.0.1' \
      -keyout server.key -out server.crt 2>openssl.log
    printf 'sbl-%s' "$(openssl rand -hex 16)" > header
  )
}

mode=${1:-local}
shift || true

case "$mode" in
  stage)
    dir=${1:-}
    [[ -n "$dir" && -d "$dir" ]] || exit 2
    shift
    stage_probe "$dir" "$@"
    exit 0
    ;;
  local|docker) ;;
  *) exit 2 ;;
esac

if [[ ${1:-} == --staged ]]; then
  work=${2:-}
  [[ -n "$work" && -d "$work" ]] || exit 2
  (( $# == 2 )) || exit 2
  work=$(cd "$work" && pwd)
else
  work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-identity.XXXXXXXX")
  trap 'rm -rf "$work"' EXIT
  stage_probe "$work" "$@"
fi

case "$mode" in
  local)
    cd "$work"
    unshare --net bash -c 'ip link set lo up && exec bash probe.sh'
    ;;
  docker)
    # Azure AMQP resolves the local hostname even for a numeric bind address.
    docker run --rm --network none --hostname localhost --cap-drop ALL --user "$(id -u):$(id -g)" \
      -v "$work:/probe:ro" -w /probe --entrypoint bash \
      mcr.microsoft.com/dotnet/aspnet:11.0.1@sha256:7307feb1b08419ff3d001b9f0280fbc090f5ec31f8de3caddac5b460e9e284a9 probe.sh
    ;;
esac
