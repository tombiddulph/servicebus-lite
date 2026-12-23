# Local TLS and SAS validation

TLS and SAS policy validation are opt-in and apply to the AMQP listener only.
When none of the variables below are set, the broker runs its default plaintext
loopback listener with unvalidated development credentials.

> [!NOTE]
> These settings apply to AMQP only. Broker administration (`5300`) and the
> separate Explorer host (`5301`) default to plaintext HTTP and remain
> unauthenticated; opt-in transit encryption is configured separately via
> [HTTPS administration](https.md). See [SECURITY.md](../SECURITY.md) for local
> safety limits.

## Environment variables

| Variable | Required | Purpose |
|---|---|---|
| `SERVICEBUSLITE_TLS_CERT_PATH` | For TLS/SAS | PEM certificate file; switches the listener from `amqp` to `amqps` (TLS 1.2 and 1.3) and rejects plaintext connections. |
| `SERVICEBUSLITE_TLS_KEY_PATH` | Optional | Separate PEM private key file if the key is not bundled in the certificate file. |
| `SERVICEBUSLITE_TLS_KEY_PASSWORD` | Optional | Password for an encrypted PEM private key. |
| `SERVICEBUSLITE_SAS_POLICIES_PATH` | For SAS | JSON file defining local SAS policies. Requires TLS variables and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`. |
| `SERVICEBUSLITE_SAS_NAMESPACE_HOST` | For SAS | Expected local namespace hostname (e.g. `127.0.0.1`, `localhost`, or a container alias) without scheme, port, or path. |

Relative file paths resolve from the process working directory.

## Fail-closed startup rules

Startup fails closed — never falling back to plaintext or unauthenticated AMQP —
if:

- TLS variables are incomplete, or `SERVICEBUSLITE_SAS_POLICIES_PATH` is set
  without TLS and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`
- the certificate or key cannot be loaded, has no private key, or is not
  currently valid
- the policy file is missing, malformed, contains unknown properties or
  duplicate policy names, or defines no policies
- `SERVICEBUSLITE_SAS_NAMESPACE_HOST` is missing or malformed

Error messages report variable names and JSON paths without echoing keys,
tokens, or passwords.

## Policy file format and token validation

```json
{
  "Policies": [
    {
      "Name": "local-synthetic-policy",
      "Key": "<synthetic-shared-access-key>",
      "Rights": ["Manage", "Send", "Listen"]
    }
  ]
}
```

- `Key` is the `SharedAccessKey` string. Signatures use HMAC-SHA256 over the
  URL-encoded resource, a newline, and the Unix expiry, matching the official
  SDK.
- `Rights` accepts a comma-separated string (`"Send,Listen"`) or an array of
  `Send`, `Listen`, and `Manage`. No right implies another:
  - `Send`: sends, scheduling, and schedule cancellation.
  - `Listen`: receives, peek, deferred receive, lock renewal, settlement,
    session enumeration, session lock renewal, and session state read/write
    (renewal and state require the owning session link).
  - `Manage`: other AMQP management operations.

CBS `put-token` requests (`servicebus.windows.net:sastoken`) must match a
configured policy name, valid signature, non-expired timestamp, matching
audience and resource hosts (matching `SERVICEBUSLITE_SAS_NAMESPACE_HOST`
case-insensitively), and a resource path covering the target entity.

Invalid tokens receive CBS `401 Unauthorized` (surfaced as
`UnauthorizedAccessException` in the .NET SDK), and unauthenticated connections
fail closed. Expiry is re-checked at operation time with no clock-skew
allowance. Outstanding deliveries require a current `Listen` grant at
settlement and again at transaction commit. A denied disposition closes
the receiver link. The connection remains available for renewal, and the
denied queue delivery can stay locked until its original deadline.

## .NET SDK client example

Omit `UseDevelopmentEmulator=true` on the messaging connection string (that flag
disables TLS), match `SERVICEBUSLITE_SAS_NAMESPACE_HOST`, set
`CustomEndpointAddress` when the port is not `5671`, and trust your local
certificate:

```csharp
var options = new ServiceBusClientOptions
{
    CustomEndpointAddress = new Uri("amqps://127.0.0.1:5672"),
    CertificateValidationCallback = (_, certificate, _, _) =>
        certificate?.GetCertHashString(HashAlgorithmName.SHA256) == "<local-certificate-sha256>"
};

await using var client = new ServiceBusClient(
    "Endpoint=sb://127.0.0.1;SharedAccessKeyName=local-synthetic-policy;SharedAccessKey=<synthetic-key>;",
    options);
```

Keep `UseDevelopmentEmulator=true` on the separate HTTP administration
connection string.

## Limitations

- **AMQP only:** broker administration and the separate Explorer host default
  to plaintext HTTP and remain unauthenticated (opt-in
  [HTTPS administration](https.md) encrypts each listener separately without
  adding authentication).
- **Static local SAS only:** Microsoft Entra ID, JWTs, RBAC, entity-level admin
  UI, mTLS / client certificates, and hot-reload are not supported. Restart the
  broker to apply policy changes.
- **Operation-time enforcement:** an AMQP link may finish attaching before its
  first operation is rejected. A denied receiver gets no message; the SDK may
  observe a closed link and return an empty receive before the next call
  reports the authorisation error.
- **Local development only:** PEM certificates must be valid at startup, client
  trust/hostname verification is the caller’s responsibility, and policy keys
  are stored in plaintext files. Use isolated synthetic credentials only.
