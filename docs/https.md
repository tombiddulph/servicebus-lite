# HTTPS administration

Broker administration (`5300`) and the separate Explorer host (`5301`) default to HTTP and are configured independently. HTTPS encrypts traffic in transit — neither listener adds authentication.

## Enable HTTPS on the broker

Set `SERVICEBUSLITE_ADMIN_HTTPS_PEM` to a PEM file containing both the server certificate and its unencrypted private key (with a SAN matching the hostname clients use):

**Bash**

```bash
umask 077
cat server.crt server.key > admin.pem
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$PWD/admin.pem" dotnet run --project src/ServiceBusLite.Native
```

**PowerShell**

```pwsh
Get-Content server.crt, server.key | Set-Content -Encoding ascii admin.pem
$env:SERVICEBUSLITE_ADMIN_HTTPS_PEM = (Resolve-Path admin.pem).Path
dotnet run --project src/ServiceBusLite.Native
```

The administration listener serves HTTPS only (AMQP is unaffected). Unset the variable to return to HTTP.

For .NET `ServiceBusAdministrationClient`, omit `UseDevelopmentEmulator=true` from the **administration** connection string (keep it on the plaintext AMQP connection):

```text
Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

## HTTPS administration on port 443

Java `ServiceBusAdministrationClient` 7.19.2 hardcodes `https://{host}` on port `443` and drops custom admin ports from the connection string. Expose the broker's admin listener on `127.0.0.1:443` either directly or via Docker port publishing.

### 1. Generate a temporary loopback certificate

Requires OpenSSL. Never commit generated keys or certificates.

**Bash**

```bash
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

**PowerShell**

```pwsh
$work = Join-Path ([IO.Path]::GetTempPath()) ("sbl-https-" + [Guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Path $work | Out-Null
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 1 `
  -keyout "$work\ca.key" -out "$work\ca.crt" `
  -subj "/CN=ServiceBusLite Test CA" `
  -addext "basicConstraints=critical,CA:TRUE" `
  -addext "keyUsage=critical,keyCertSign,cRLSign"
@"
basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1,DNS:localhost
"@ | Set-Content -Encoding ascii "$work\server.ext"
openssl req -newkey rsa:2048 -sha256 -nodes `
  -keyout "$work\server.key" -out "$work\server.csr" `
  -subj "/CN=127.0.0.1"
openssl x509 -req -in "$work\server.csr" `
  -CA "$work\ca.crt" -CAkey "$work\ca.key" -CAcreateserial `
  -out "$work\server.crt" -days 1 -sha256 -extfile "$work\server.ext"
Get-Content "$work\server.crt", "$work\server.key" | Set-Content -Encoding ascii "$work\admin.pem"
```

### 2. Start the broker on 127.0.0.1:443

**Directly** (on Linux, binding port `443` requires root, `CAP_NET_BIND_SERVICE`, or `net.ipv4.ip_unprivileged_port_start=443`):

**Bash**

```bash
SERVICEBUSLITE_ADMIN_PORT=443 \
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$work/admin.pem" \
  servicebus-lite
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_ADMIN_PORT = '443'
$env:SERVICEBUSLITE_ADMIN_HTTPS_PEM = "$work\admin.pem"
servicebus-lite
```

**Or with Docker** (keep container port `5300` and publish host `127.0.0.1:443`; on Linux make the ephemeral PEM readable by container UID `1654`):

**Bash**

```bash
chmod 0644 "$work/admin.pem"
docker run --rm --name servicebus-lite-https \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_ADMIN_HTTPS_PEM=/run/secrets/admin.pem \
  -v "$work/admin.pem:/run/secrets/admin.pem:ro" \
  -p 127.0.0.1:443:5300 -p 127.0.0.1:5672:5672 \
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

**PowerShell**

```pwsh
docker run --rm --name servicebus-lite-https `
  -e SERVICEBUSLITE_CONTAINER_BIND=true `
  -e SERVICEBUSLITE_ADMIN_HTTPS_PEM=/run/secrets/admin.pem `
  -v "${work}\admin.pem:/run/secrets/admin.pem:ro" `
  -p 127.0.0.1:443:5300 -p 127.0.0.1:5672:5672 `
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

Check readiness against the temporary CA:

**Bash**

```bash
curl -fsS --cacert "$work/ca.crt" https://127.0.0.1/health
```

**PowerShell**

```pwsh
curl.exe -fsS --cacert "$work\ca.crt" https://127.0.0.1/health
```

### Java administration client trust

Omit the port and `UseDevelopmentEmulator=true`:

```text
Endpoint=sb://127.0.0.1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

Import the temporary CA into a PKCS#12 truststore and pass it to the client JVM (not to Maven itself):

**Bash**

```bash
keytool -importcert -alias servicebuslite-ca -file "$work/ca.crt" \
  -keystore "$work/truststore.p12" -storetype PKCS12 \
  -storepass changeit -noprompt
java -Djavax.net.ssl.trustStore="$work/truststore.p12" \
  -Djavax.net.ssl.trustStoreType=PKCS12 \
  -Djavax.net.ssl.trustStorePassword=changeit \
  -cp app.jar YourAdministrationClass
```

**PowerShell**

```pwsh
keytool -importcert -alias servicebuslite-ca -file "$work\ca.crt" `
  -keystore "$work\truststore.p12" -storetype PKCS12 `
  -storepass changeit -noprompt
java "-Djavax.net.ssl.trustStore=$work\truststore.p12" `
  "-Djavax.net.ssl.trustStoreType=PKCS12" `
  "-Djavax.net.ssl.trustStorePassword=changeit" `
  -cp app.jar YourAdministrationClass
```

To run the repository's Linux Java HTTPS admin probe: `tests/java/run-https-admin.sh /path/to/servicebus-lite` (passes the truststore via `-Dsurefire.jvmArgs` in [tests/java/pom.xml](../tests/java/pom.xml)).

### Go administration client trust

`azservicebus/admin` `v1.11.0` always uses HTTPS and ignores `UseDevelopmentEmulator=true`. Both portless (`Endpoint=sb://127.0.0.1;...`) and custom HTTPS ports (`Endpoint=sb://127.0.0.1:15444;...`) work:

```text
Endpoint=sb://127.0.0.1:443;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

Trust the temporary CA via `SSL_CERT_FILE` (or a custom `tls.Config`):

**Bash**

```bash
SSL_CERT_FILE="$work/ca.crt" go test ./...
```

**PowerShell**

```pwsh
$env:SSL_CERT_FILE = "$work\ca.crt"
go test ./...
```

The repository's Linux probes are `tests/go/run-https-admin.sh /path/to/servicebus-lite` (port `443`) and `tests/go/ci-smoke.sh` (ephemeral HTTPS port).

## Enable HTTPS on Explorer

Set `SERVICEBUSLITE_EXPLORER_HTTPS_PEM` (falls back to `SERVICEBUSLITE_ADMIN_HTTPS_PEM` when unset):

**Bash**

```bash
SERVICEBUSLITE_EXPLORER_HTTPS_PEM="$PWD/explorer.pem" \
  dotnet run --project src/ServiceBusLite.Explorer.Host
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_EXPLORER_HTTPS_PEM = (Resolve-Path explorer.pem).Path
dotnet run --project src/ServiceBusLite.Explorer.Host
```

If you pin `SERVICEBUSLITE_EXPLORER_ORIGIN`, use the matching `https://` scheme, host, and port. Keep private keys readable only by your user and out of Git.
