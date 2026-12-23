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
