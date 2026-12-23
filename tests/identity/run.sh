#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d "${TMPDIR:-/tmp}/sbl-identity.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
publish=(-c Release -warnaserror)
if [[ ${2:-} == --no-build ]]; then
  publish+=(--no-build)
fi
dotnet publish src/ServiceBusLite.Native "${publish[@]}" -p:PublishAot=false -o "$work/broker"
dotnet publish tests/identity "${publish[@]}" -o "$work/client"
cp tests/identity/probe.sh "$work/"
(
  cd "$work"
  umask 077
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -sha256 \
    -subj '/CN=127.0.0.1' -addext 'subjectAltName=IP:127.0.0.1' \
    -keyout server.key -out server.crt 2>openssl.log
  printf 'sbl-%s' "$(openssl rand -hex 16)" > header
)
case "${1:-local}" in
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
  *) exit 2 ;;
esac
