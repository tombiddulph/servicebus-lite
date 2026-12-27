# Offline configuration validation

Validate a `Config.json` topology file before starting the broker:

**Bash**

```bash
servicebus-lite validate samples/Config.json
servicebus-lite validate samples/Config.json --json
```

**PowerShell**

```pwsh
servicebus-lite validate samples\Config.json
servicebus-lite validate samples\Config.json --json
```

The standalone native executable (`ServiceBusLite.Native`) accepts the same arguments. Validation uses the broker's startup parser and `SERVICEBUSLITE_SQL_*` limits without starting a broker, opening listeners, loading credentials, or touching broker storage.

## Exit codes and output

- **`0`:** Valid configuration (including warning-only results).
- **`1`:** Invalid configuration, unreadable file, or invalid validation settings.
- **`2`:** Incorrect CLI usage (written to stderr).

`--json` writes a single object to stdout with a `diagnostics` array (empty when clean). Each item has `severity` (`error` or `warning`), `code`, `path`, and `message`:

```json
{"diagnostics":[{"severity":"warning","code":"SBLV101","path":"$.UserConfig.Namespaces[0].Topics[0].Subscriptions","message":"Topic has no subscriptions."}]}
```

## Diagnostic codes

| Code | Severity | Meaning |
| --- | --- | --- |
| `SBLV001` | error | Malformed JSON or unsupported/invalid configuration. |
| `SBLV002` | error | File or validation settings could not be read. |
| `SBLV003` | error | Duplicate entity or rule name. |
| `SBLV004` | error | Forwarding target does not exist in the file. |
| `SBLV005` | error | Forwarding cycle. |
| `SBLV006` | error | Invalid SQL filter or action. |
| `SBLV101` | warning | Topic has no subscriptions. |
| `SBLV102` | warning | A forwarding path exceeds four hops (may not be portable to Azure Service Bus). |

The parser reports the first structural error; fix it and rerun for subsequent errors. Advisories run after parsing succeeds. Diagnostics omit configuration values and raw parser exception text to avoid leaking input data.
