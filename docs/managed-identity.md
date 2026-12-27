# Synthetic managed identity for local AMQP

This experimental mode lets a .NET app use `ManagedIdentityCredential` or `DefaultAzureCredential` against a local broker by implementing the system-assigned [App Service HTTP endpoint shape](https://learn.microsoft.com/azure/app-service/overview-managed-identity#rest-endpoint-reference). The broker never contacts Azure and issues opaque, process-local test values with no cloud identity, signature, or RBAC.

## Run the isolated probe (Linux)

Requires the .NET 11 SDK, Bash, and OpenSSL (for `local`, also `unshare` privileges and `iproute2`):

```bash
# Local processes in an isolated network namespace
bash tests/identity/run.sh local

# Broker and clients in a single container with --network none
bash tests/identity/run.sh docker
```

The [runner](../tests/identity/run.sh) creates an ephemeral `127.0.0.1` certificate and synthetic header, starts a headless broker, and runs [tests/identity/Program.cs](../tests/identity/Program.cs) with process-local certificate trust (covering send, peek-lock, abandon, redelivery, completion, and negative security cases).

## Configure a local application

Bind all listeners to IPv4 loopback in the same network namespace and generate a fresh header (`sbl-` plus 32 hex digits) per run:

**Bash**

```bash
header="sbl-$(openssl rand -hex 16)"
```

**PowerShell**

```pwsh
$bytes = [byte[]]::new(16)
[Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
$header = 'sbl-' + ([Convert]::ToHexString($bytes).ToLowerInvariant())
```

### Broker settings

| Environment variable | Example |
| --- | --- |
| `SERVICEBUSLITE_IDENTITY_PORT` | `15303` |
| `SERVICEBUSLITE_IDENTITY_HEADER` | Value of `$header` |
| `SERVICEBUSLITE_AMQP_PORT` | `15671` |
| `SERVICEBUSLITE_TLS_CERT_PATH` | Absolute path to server certificate |
| `SERVICEBUSLITE_TLS_KEY_PATH` | Absolute path to private key |
| `SERVICEBUSLITE_ADMIN_PORT` | `15301` |

Both identity variables must be set together alongside valid [AMQP TLS](tls-and-sas.md), with `SERVICEBUSLITE_CONTAINER_BIND` unset/`false` and no SAS policies configured. Leave local management disabled.

### Client settings (client process only)

| Environment variable | Value |
| --- | --- |
| `IDENTITY_ENDPOINT` | `http://127.0.0.1:15303/identity` |
| `IDENTITY_HEADER` | Same synthetic `$header` |
| `AZURE_TOKEN_CREDENTIALS` | `ManagedIdentityCredential` (restricts `DefaultAzureCredential`) |
| `SSL_CERT_FILE` | Trusted test certificate or issuing CA (Linux) |

Connect using the token-credential overload and literal loopback namespace (do not pass a connection string):

```csharp
using Azure.Identity;
using Azure.Messaging.ServiceBus;

var credential = new ManagedIdentityCredential(ManagedIdentityId.SystemAssigned);
// Or with AZURE_TOKEN_CREDENTIALS=ManagedIdentityCredential: new DefaultAzureCredential()
await using var client = new ServiceBusClient("127.0.0.1", credential,
    new ServiceBusClientOptions { CustomEndpointAddress = new Uri("amqps://127.0.0.1:15671") });
await using var sender = client.CreateSender("orders");
await sender.SendMessageAsync(new ServiceBusMessage("synthetic"));
```

## Limits

- Accepts only `GET /identity` on literal IPv4 loopback with `X-IDENTITY-HEADER`, `api-version=2019-08-01`, and `resource=https://servicebus.azure.net/` (trailing slash optional). Rejects browser origins, identity selectors, and unknown parameters; sets `Cache-Control: no-store`.
- Issued tokens grant send and listen for `127.0.0.1` and expire after 1 hour (renewable in the final 5 minutes). Settlement and transaction commit re-check the active grant; restarting the broker invalidates all tokens.
- Anyone holding the header can request access. No user-assigned identities, Entra validation, RBAC, or IMDS endpoint are provided.
