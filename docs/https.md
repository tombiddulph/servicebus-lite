# HTTPS administration

Administration remains HTTP by default. To opt in to HTTPS, set
`SERVICEBUSLITE_ADMIN_HTTPS_PEM` to the path of a PEM file containing both the
server certificate and its private key:

```sh
umask 077
cat server.crt server.key > admin.pem
SERVICEBUSLITE_ADMIN_HTTPS_PEM="$PWD/admin.pem" dotnet run --project src/ServiceBusLite
```

The file is loaded by Kestrel. Keep the private key readable only by the
service account and provide a certificate whose subject matches the hostname
clients use. When HTTPS is enabled the administration listener (including the
Explorer) serves HTTPS only; the AMQP listener is unchanged. Unset the variable
to retain the default HTTP behaviour.

The administration API does not add authentication. HTTPS protects traffic in
transit but does not authorise clients; restrict network access and use
synthetic data where appropriate.

Use a currently valid certificate with a subject alternative name matching
the address, and an unencrypted private key. Trust the issuing CA in the
client environment. For example, check readiness with
`curl --cacert ca.crt https://127.0.0.1:5300/health`. If you set
`SERVICEBUSLITE_UI_ORIGIN`, use the same HTTPS scheme, hostname and port.
Browser origin and host restrictions still apply. Keep PEM files out of Git.

For .NET `ServiceBusAdministrationClient`, omit `UseDevelopmentEmulator=true`
from the **administration** connection string to use HTTPS:

```text
Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;
```

Keep the flag on the separate plaintext AMQP connection. See the
[MassTransit probe](../tests/masstransit/README.md) for a Linux test that
trusts a temporary certificate for one client process.
