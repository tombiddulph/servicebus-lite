#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

broker="${1:-${SERVICEBUSLITE_BROKER:-}}"
if [[ -z "$broker" || ! -x "$broker" ]]; then
  echo "Usage: tests/java/run-https-admin.sh /path/to/servicebus-lite" >&2
  echo "Set SERVICEBUSLITE_BROKER to a broker executable instead of passing it." >&2
  exit 2
fi

amqp_port="${SERVICEBUSLITE_HTTPS_ADMIN_AMQP_PORT:-15693}"
admin_port=443

for required in openssl keytool curl; do
  if ! command -v "$required" >/dev/null 2>&1; then
    echo "$required is required for the Java HTTPS 443 administration probe." >&2
    exit 2
  fi
done
if ! command -v java >/dev/null 2>&1; then
  echo "java is required for the Java HTTPS 443 administration probe." >&2
  exit 2
fi

if (exec 3<>"/dev/tcp/127.0.0.1/${admin_port}") 2>/dev/null; then
  echo "Port ${admin_port} is already in use; refusing to reuse an existing listener." >&2
  exit 2
fi

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/sbl-java-https.XXXXXX")"
broker_pid=""
sysctl_original=""

cleanup() {
  if [[ -n "${broker_pid:-}" ]] && kill -0 "$broker_pid" 2>/dev/null; then
    kill -TERM "$broker_pid" 2>/dev/null || true
    wait "$broker_pid" 2>/dev/null || true
  fi
  if [[ -n "${sysctl_original:-}" ]]; then
    sudo -n sysctl -w "net.ipv4.ip_unprivileged_port_start=${sysctl_original}" >/dev/null 2>&1 || true
  fi
  rm -rf "$work_dir"
}
trap cleanup EXIT INT TERM

# Binding 127.0.0.1:443 needs root, CAP_NET_BIND_SERVICE, or the Linux
# unprivileged port start lowered. GitHub-hosted runners provide passwordless sudo.
if (( EUID != 0 )) && [[ -r /proc/sys/net/ipv4/ip_unprivileged_port_start ]]; then
  port_start="$(cat /proc/sys/net/ipv4/ip_unprivileged_port_start)"
  if [[ "$port_start" =~ ^[0-9]+$ ]] && (( port_start > admin_port )) &&
     command -v sudo >/dev/null 2>&1 &&
     sudo -n sysctl -w "net.ipv4.ip_unprivileged_port_start=${admin_port}" >/dev/null 2>&1; then
    sysctl_original="$port_start"
  fi
fi

umask 077
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 2 \
  -keyout "$work_dir/ca.key" -out "$work_dir/ca.crt" \
  -subj "/CN=ServiceBusLite Test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" >/dev/null 2>&1
cat >"$work_dir/server.ext" <<'EOF'
basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1,DNS:localhost
EOF
openssl req -newkey rsa:2048 -sha256 -nodes \
  -keyout "$work_dir/server.key" -out "$work_dir/server.csr" \
  -subj "/CN=127.0.0.1" >/dev/null 2>&1
openssl x509 -req -in "$work_dir/server.csr" \
  -CA "$work_dir/ca.crt" -CAkey "$work_dir/ca.key" -CAcreateserial \
  -out "$work_dir/server.crt" -days 2 -sha256 -extfile "$work_dir/server.ext" >/dev/null 2>&1
cat "$work_dir/server.crt" "$work_dir/server.key" >"$work_dir/admin.pem"
chmod 600 "$work_dir/admin.pem"
keytool -importcert -alias servicebuslite-ca -file "$work_dir/ca.crt" \
  -keystore "$work_dir/truststore.p12" -storetype PKCS12 \
  -storepass changeit -noprompt >/dev/null 2>&1

echo "Java runtime: $(java -version 2>&1 | sed -n '1p')"
echo "Starting a fresh servicebus-lite broker on AMQP ${amqp_port} and HTTPS administration 127.0.0.1:${admin_port}."
SERVICEBUSLITE_AMQP_PORT="$amqp_port" \
SERVICEBUSLITE_ADMIN_PORT="$admin_port" \
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$work_dir/admin.pem" \
SERVICEBUSLITE_UI_ENABLED=false \
SERVICEBUSLITE_METADATA_PATH="$work_dir/broker.db" \
  "$broker" >"$work_dir/broker.log" 2>&1 &
broker_pid=$!

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  if ! kill -0 "$broker_pid" 2>/dev/null; then
    echo "servicebus-lite exited before readiness." >&2
    echo "Binding port ${admin_port} may require root, CAP_NET_BIND_SERVICE, or sudo sysctl net.ipv4.ip_unprivileged_port_start=${admin_port}." >&2
    cat "$work_dir/broker.log" >&2 || true
    exit 1
  fi
  if curl --fail --silent --max-time 1 --cacert "$work_dir/ca.crt" \
      "https://127.0.0.1:${admin_port}/health" | grep -q '"ready":true'; then
    echo "Broker is ready over HTTPS ${admin_port}."
    break
  fi
  sleep 0.1
done
if (( SECONDS >= deadline )); then
  echo "Timed out waiting for https://127.0.0.1:${admin_port}/health." >&2
  echo "Binding port ${admin_port} may require root, CAP_NET_BIND_SERVICE, or sudo sysctl net.ipv4.ip_unprivileged_port_start=${admin_port}." >&2
  cat "$work_dir/broker.log" >&2 || true
  exit 1
fi

export SERVICEBUSLITE_HTTPS_ADMIN_READY=true
"${script_dir}/mvnw" -f "${script_dir}/pom.xml" -B \
  -Dsurefire.jvmArgs="-Djavax.net.ssl.trustStore=${work_dir}/truststore.p12 -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword=changeit" \
  -Dtest=HttpsAdministrationLiveTest test
