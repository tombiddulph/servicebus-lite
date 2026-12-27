# Offline configuration validation

Validate a topology before starting the broker:

```sh
servicebus-lite validate samples/Config.json
servicebus-lite validate samples/Config.json --json
```

The native executable also accepts these arguments. Validation reads the named
file and uses the broker's startup parser and SQL settings (including the
`SERVICEBUSLITE_SQL_*` environment settings). It does not start a broker,
open listeners, load security credentials, or create or modify broker data.
It validates the file alone, not entities already present in a running broker
or metadata database.

Exit status is **0** for valid configurations, including warning-only results;
**1** for invalid configuration, unreadable files, or invalid validation
settings; and **2** for incorrect command usage. Readable diagnostics go to
standard output; usage errors go to standard error. `--json` writes one object
to standard output, with a `diagnostics` array. Each item contains `severity`
(`error` or `warning`), `code`, `path` and `message`. An empty array means no
findings. For example:

```json
{"diagnostics":[{"severity":"warning","code":"SBLV101","path":"$.UserConfig.Namespaces[0].Topics[0].Subscriptions","message":"Topic has no subscriptions."}]}
```

Stable diagnostic codes:

| Code | Severity | Meaning |
| --- | --- | --- |
| `SBLV001` | error | Malformed JSON or unsupported/invalid configuration. |
| `SBLV002` | error | File or validation settings could not be read. |
| `SBLV003` | error | Duplicate name. |
| `SBLV004` | error | Forwarding target does not exist in the file. |
| `SBLV005` | error | Forwarding cycle. |
| `SBLV006` | error | Invalid SQL filter or action. |
| `SBLV101` | warning | Topic has no subscriptions. This can be intentional. |
| `SBLV102` | warning | A possible forwarding path exceeds four hops, which may not be portable to Azure Service Bus. |

The parser reports the first structural error; fix it and rerun to find any
subsequent errors. Advisories are reported only after parsing succeeds. The hop
check considers both regular and dead-letter forwarding links, including topic
subscription links. It is a conservative topology advisory, not a broker
runtime hop limit or a guarantee that a particular message takes that path.
Cycles are structural errors, not hop-limit warnings.

Diagnostics deliberately omit configuration values and parser exception text.
Paths use schema names and array indices; if a failure involves an arbitrary
property name, the path stops at its containing object. Malformed JSON reports
the root path (`$`) because the parser's JSON path can contain arbitrary input.
