# Local TLS and SAS validation

TLS and SAS policy validation are opt-in and apply to the **AMQP listener only**. By default, the broker listens on plaintext loopback without credential checks.

> [!NOTE]
> Broker HTTP administration (`5300`) and the separate Explorer host (`5301`) default to plaintext HTTP and remain unauthenticated. Configure transit encryption separately in [HTTPS administration](https.md).

## Environment variables

| Variable | Required | Purpose |
| --- | --- | --- |
| `SERVICEBUSLITE_TLS_CERT_PATH` | For TLS/SAS | PEM certificate file; switches AMQP to `amqps` (TLS 1.2/1.3) and rejects plaintext connections. |
| `SERVICEBUSLITE_TLS_KEY_PATH` | Optional | Separate PEM private key file if not bundled in the certificate file. |
| `SERVICEBUSLITE_TLS_KEY_PASSWORD` | Optional | Password for an encrypted PEM private key. |
| `SERVICEBUSLITE_SAS_POLICIES_PATH` | For SAS | JSON file defining local SAS policies (requires TLS and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`). |
| `SERVICEBUSLITE_SAS_NAMESPACE_HOST` | For SAS | Expected local namespace hostname (e.g. `127.0.0.1`, `localhost`, or a container alias) without scheme, port, or path. |

Relative paths resolve from the working directory. Startup fails closed (never falling back to plaintext or unauthenticated AMQP) if any TLS or SAS setting, certificate, or policy file is missing, invalid, or incomplete. Error output names the variable or JSON path without echoing keys or passwords.

## Policy file format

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

- `Key` is the `SharedAccessKey` signed with HMAC-SHA256 matching the official SDK.
- `Rights` accepts a comma-separated string (`"Send,Listen"`) or an array of `Send`, `Listen`, and `Manage` (no right implies another):
  - `Send`: sends, scheduling, and schedule cancellation.
  - `Listen`: receives, peek, deferred receive, lock renewal, settlement, session enumeration, and session state.
  - `Manage`: other AMQP management operations.

CBS `put-token` requests must match a configured policy, valid signature, non-expired timestamp, `SERVICEBUSLITE_SAS_NAMESPACE_HOST` (case-insensitive), and target entity path. Invalid tokens return CBS `401 Unauthorized` (`UnauthorizedAccessException` in .NET). Expiry is re-checked at operation time with no clock-skew allowance, including at settlement and transaction commit.

## .NET SDK client example

Omit `UseDevelopmentEmulator=true` on the AMQP connection string (that flag disables TLS), set `CustomEndpointAddress` when not using port `5671`, and trust your local certificate:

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

Keep `UseDevelopmentEmulator=true` on the separate HTTP administration connection string.

## Limitations

- **AMQP only:** HTTP administration and Explorer remain unauthenticated; enable [HTTPS administration](https.md) separately for transit encryption.
- **Static local SAS only:** No Entra ID, JWTs, RBAC, mTLS, or hot-reload (restart the broker after editing the policy file).
- **Operation-time enforcement:** A link may finish attaching before its first operation fails with an authorisation error.
- **Local use only:** Certificates must be valid at startup, client trust/hostname verification is the caller's responsibility, and policy keys live in plaintext JSON files.
