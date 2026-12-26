# HTTPS administration

Broker administration and the separate Explorer host are HTTP by default and
configured independently. Both remain unauthenticated even over HTTPS.

## Broker administration

To opt in to HTTPS for the headless broker's administration listener, set
`SERVICEBUSLITE_ADMIN_HTTPS_PEM` to the path of a PEM file containing both the
server certificate and its private key:

```sh
umask 077
cat server.crt server.key > admin.pem
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$PWD/admin.pem" dotnet run --project src/ServiceBusLite.Native
```

The file is loaded by Kestrel on the administration listener (`5300` by
default), which serves `/health`, SDK Atom administration, and optional
Prometheus `/metrics`. It never serves Explorer or its JSON API. When HTTPS is
enabled, that listener serves HTTPS only; the AMQP listener is unchanged. Unset
the variable to retain the default HTTP behaviour.

## HTTPS administration on port 443

Java `ServiceBusAdministrationClient` 7.19.2 hardcodes `https://{host}` and
drops a custom administration port from the connection string, so it always
connects to HTTPS port `443`. The broker still listens on its configured
`SERVICEBUSLITE_ADMIN_PORT`; expose that listener on host port `443` either by
setting the port directly or by publishing a container port.

### Temporary loopback certificate

Create an ephemeral CA and a server certificate with SANs for `127.0.0.1` and
`localhost` in a temporary directory. Never commit these files; they are for
local tests only.

```sh
work="$(mktemp -d "${TMPDIR:-/tmp}/sbl-https.XXXXXX")"
umask 077
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 1 \
  -keyout "$work/ca.key" -out "$work/ca.crt" \
  -subj "/CN=ServiceBusLite Test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"
cat >"$work/server.ext" <<'EOF'
basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1,DNS:localhost
EOF
openssl req -newkey rsa:2048 -sha256 -nodes \
  -keyout "$work/server.key" -out "$work/server.csr" \
  -subj "/CN=127.0.0.1"
openssl x509 -req -in "$work/server.csr" \
  -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
  -out "$work/server.crt" -days 1 -sha256 -extfile "$work/server.ext"
cat "$work/server.crt" "$work/server.key" >"$work/admin.pem"
chmod 600 "$work/admin.pem"
```

### Start the broker on 127.0.0.1:443

With a native broker or the `.NET` tool, bind the administration listener
directly to `443` (root, `CAP_NET_BIND_SERVICE`, or Linux
`net.ipv4.ip_unprivileged_port_start=443` is required for a privileged port):

```sh
SERVICEBUSLITE_ADMIN_PORT=443 \
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$work/admin.pem" \
  servicebus-lite
```

With Docker, keep the container administration port at its default `5300`,
enable container binding, and publish it only on host loopback port `443`. The
container process runs as UID `1654`, so make the ephemeral PEM readable by that
user inside the container (or change its ownership):

```sh
chmod 0644 "$work/admin.pem"
docker run --rm --name servicebus-lite-https \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_ADMIN_HTTPS_PEM=/run/secrets/admin.pem \
  -v "$work/admin.pem:/run/secrets/admin.pem:ro" \
  -p 127.0.0.1:443:5300 -p 127.0.0.1:5672:5672 \
  ghcr.io/tombiddulph/servicebus-lite:0.1.1
```

Check readiness with the temporary CA:

```sh
curl --cacert "$work/ca.crt" https://127.0.0.1/health
```

### Java administration client trust

Java `ServiceBusAdministrationClient` always uses HTTPS port `443`; its
connection string omits the custom administration port and does not include
`UseDevelopmentEmulator=true`:

```text
Endpoint=sb://127.0.0.1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

Import the temporary CA into a PKCS#12 truststore and pass it to the JVM that
runs the client (not to Maven itself, because replacing Maven's truststore
prevents it from downloading plugins):

```sh
keytool -importcert -alias servicebuslite-ca -file "$work/ca.crt" \
  -keystore "$work/truststore.p12" -storetype PKCS12 \
  -storepass changeit -noprompt
java -Djavax.net.ssl.trustStore="$work/truststore.p12" \
  -Djavax.net.ssl.trustStoreType=PKCS12 \
  -Djavax.net.ssl.trustStorePassword=changeit \
  -cp app.jar YourAdministrationClass
```

The repository probe starts a loopback broker on `443`, generates the
temporary CA, server certificate and truststore, and runs queue, topic,
subscription, rule, namespace and runtime-property operations over
`https://127.0.0.1`:

```sh
tests/java/run-https-admin.sh /path/to/servicebus-lite
```

Its Maven invocation passes the truststore through the `surefire.jvmArgs`
property defined in [`tests/java/pom.xml`](../tests/java/pom.xml):
`-Dsurefire.jvmArgs="-Djavax.net.ssl.trustStore=... -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword=changeit"`.

### Go administration client trust

`azservicebus/admin` `v1.11.0` always dials HTTPS and ignores
`UseDevelopmentEmulator=true` for administration. Its connection string can
use either `Endpoint=sb://127.0.0.1:443;...` (or a custom HTTPS port) or the
portless `Endpoint=sb://127.0.0.1;...` form; omit
`UseDevelopmentEmulator=true`:

```text
Endpoint=sb://127.0.0.1:443;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

Trust the temporary CA for the Go process with `SSL_CERT_FILE`, or load it into
a custom `tls.Config` passed through the client's HTTP transport:

```sh
SSL_CERT_FILE="$work/ca.crt" go test ./...
```

The repository probe exercises queue, topic, subscription, rule, namespace and
runtime-property administration over HTTPS on port `443`:

```sh
tests/go/run-https-admin.sh /path/to/servicebus-lite
```

Go also accepts unprivileged HTTPS administration ports (for example
`Endpoint=sb://127.0.0.1:15444;...`); `tests/go/ci-smoke.sh` runs the same probe
against an ephemeral port in addition to the port `443` script.

The port `443` scripts attempt to lower Linux's unprivileged port threshold with
`sudo sysctl -w net.ipv4.ip_unprivileged_port_start=443` when not run as root,
and restore it on exit. If `sudo` is unavailable, run them as root or use the
Docker port-publishing recipe above.

## Explorer host

The separate [Explorer host](management-ui.md) has its own listener (`5301` by
default). Set `SERVICEBUSLITE_EXPLORER_HTTPS_PEM` to a PEM certificate and key
to serve the Explorer shell, SignalR hub, JSON API, and `/health` over HTTPS.
If `SERVICEBUSLITE_EXPLORER_HTTPS_PEM` is unset, the host falls back to
`SERVICEBUSLITE_ADMIN_HTTPS_PEM` when that variable is present.

```sh
SERVICEBUSLITE_EXPLORER_HTTPS_PEM="$PWD/explorer.pem" \
  dotnet run --project src/ServiceBusLite.Explorer.Host
```

If you pin `SERVICEBUSLITE_EXPLORER_ORIGIN` (or the legacy
`SERVICEBUSLITE_UI_ORIGIN` fallback), use the same HTTPS scheme, hostname, and
port as the Explorer listener. Browser host and origin restrictions still
apply.

## Certificates and limits

Keep private keys readable only by the service account and provide a
currently valid certificate with a subject alternative name matching the
hostname clients use, and an unencrypted private key. Trust the issuing CA in
the client environment. For example, check broker readiness with
`curl --cacert ca.crt https://127.0.0.1:5300/health`. Keep PEM files out of Git.

Neither listener adds authentication. HTTPS protects traffic in transit but
does not authorise clients; the private local management channel between
Explorer and broker is a same-user transport and does not change the browser
host's unauthenticated status. Restrict network access and use synthetic data
where appropriate.

For .NET `ServiceBusAdministrationClient`, omit `UseDevelopmentEmulator=true`
from the **administration** connection string to use HTTPS:

```text
Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

Keep the flag on the separate plaintext AMQP connection. See the
[MassTransit probe](../tests/masstransit/README.md) for a Linux test that
trusts a temporary certificate for one client process.
