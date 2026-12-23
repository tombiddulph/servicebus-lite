# Synthetic managed identity for local AMQP

This experimental mode lets a .NET application use `ManagedIdentityCredential`
or `DefaultAzureCredential` against its own local broker. It implements the
system-assigned [App Service HTTP request shape](https://learn.microsoft.com/azure/app-service/overview-managed-identity#rest-endpoint-reference).
The broker never contacts Azure. It issues opaque, process-local test values
with no signature, cloud identity, tenant, roles or Azure permissions.

## Try the isolated examples

Run either command from the repository root on Linux with the .NET 11 SDK,
Bash and OpenSSL:

```sh
# Local processes in a new network namespace (requires unshare privileges and iproute2)
bash tests/identity/run.sh local

# Broker and clients in one disposable container with --network none
bash tests/identity/run.sh docker
```

Build and image download may need network access. During the test only loopback
is available. The [runner](../tests/identity/run.sh) generates an ephemeral PEM
certificate with an IP subject alternative name for `127.0.0.1`, a private
key and a synthetic header. It starts a headless broker with the default
`orders` queue and no local management channel or Explorer host. Each
[client](../tests/identity/Program.cs) runs in a fresh process with an empty
home, a cleared environment and process-local certificate trust. Nothing is added to the machine trust store.

Both examples verify send, peek-lock receive, abandon, redelivery, completion
and an empty peek. The negative cases check a port collision, HTTP 403 for a
wrong identity header, unissued bearers on send and receive, SAS rejection,
an untrusted certificate and a hostname mismatch. The runner withholds raw
process logs on failure. Solution builds compile the probe. Both **Test** and
the manual **Integration → identity** workflow run the container example. No
container ports are published. Separate bridge-network containers cannot reach
each other’s loopback interfaces.

## Configure a local application

Use a trusted, disposable environment. Bind all listeners to IPv4 loopback and
keep the client and broker in the same network namespace. The following values
match the examples. Supply a fresh header (`sbl-` followed by 32 hex digits,
e.g. `header="sbl-$(openssl rand -hex 16)"`) per run. Treat it and the bearer
as sensitive even though they are synthetic. Never reuse an Azure header.

| Broker setting | Example |
|---|---|
| `SERVICEBUSLITE_IDENTITY_PORT` | `15303` |
| `SERVICEBUSLITE_IDENTITY_HEADER` | Value of `$header` |
| `SERVICEBUSLITE_AMQP_PORT` | `15671` |
| `SERVICEBUSLITE_TLS_CERT_PATH` | Absolute path to the test server certificate |
| `SERVICEBUSLITE_TLS_KEY_PATH` | Absolute path to its private key |
| `SERVICEBUSLITE_ADMIN_PORT` | `15301` |

The broker is headless; leave `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED` unset
and do not start an Explorer host for this probe.

With both identity settings absent the listener is disabled. Supplying either
requires both, a valid [AMQP TLS configuration](tls-and-sas.md), a distinct
available port and `SERVICEBUSLITE_CONTAINER_BIND` unset or `false`. SAS
policy settings are mutually exclusive with this mode. Invalid settings or
bind failures stop startup. The broker ignores client-side identity variables.

Pass these variables **only to the isolated client process**:

| Client setting | Value |
|---|---|
| `IDENTITY_ENDPOINT` | `http://127.0.0.1:15303/identity` |
| `IDENTITY_HEADER` | Same synthetic `$header` |
| `AZURE_TOKEN_CREDENTIALS` | `ManagedIdentityCredential` to constrain the default credential chain |
| `SSL_CERT_FILE` | On Linux, path to the trusted test certificate or its issuing CA |

Use the token-credential overload and a literal loopback namespace. Keep
certificate and hostname validation enabled. Do not pass an emulator
connection string. For example, with `Azure.Identity` 1.21.0 and
`Azure.Messaging.ServiceBus` 7.21.0:

```csharp
using Azure.Identity;
using Azure.Messaging.ServiceBus;

var credential = new ManagedIdentityCredential(ManagedIdentityId.SystemAssigned);
// Alternatively, with the restricted chain above: new DefaultAzureCredential()
await using var client = new ServiceBusClient("127.0.0.1", credential,
    new ServiceBusClientOptions { CustomEndpointAddress = new Uri("amqps://127.0.0.1:15671") });
await using var sender = client.CreateSender("orders");
await sender.SendMessageAsync(new ServiceBusMessage("synthetic"));
```

## Boundary and limits

The dedicated HTTP listener accepts only `GET /identity` with the exact
loopback authority, one `X-IDENTITY-HEADER`, `api-version=2019-08-01` and
`resource=https://servicebus.azure.net/` (trailing slash optional). It rejects
browser origins, identity selectors, unknown parameters and other resources.
Responses use `Cache-Control: no-store`. HTTP on loopback is plaintext; never
forward this endpoint or expose it on a shared host.

The broker checks the synthetic value on AMQP CBS `put-token` requests for
`127.0.0.1`, granting send and listen for the requested path. Values expire
after one hour; requests in the final five minutes get a replacement and the
old value works until its original expiry. Outstanding deliveries require
a current listen grant at settlement and at transaction commit. A denied
disposition closes the receiver link; a queue delivery may stay locked until
its deadline. A renewed grant on the same connection covers existing links.
Restarting the broker invalidates all values. Anyone with the header can
request messaging access. This mode
provides no user-assigned identities, Entra validation, RBAC or IMDS endpoint.
Broker administration and the separate Explorer host remain unauthenticated,
including over HTTPS.
