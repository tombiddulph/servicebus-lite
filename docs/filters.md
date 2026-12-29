# Subscription filters

Subscription rules are evaluated independently. A subscription with no rules matches everything; once any rule is added, only matching rules route messages. Matching rules without actions share one unmodified copy; each matching rule with an action produces its own copy with that action applied.

## Correlation filters

Correlation filters (`FilterType: "Correlation"`) match specified properties by exact equality and ignore unspecified ones:

- **System properties:** `CorrelationId`, `ContentType`, `Label` (`Subject`), `MessageId`, `ReplyTo`, `ReplyToSessionId`, `SessionId`, and `To`.
- **Application properties:** Exact equality on non-null scalars (string, finite number, or boolean in `Config.json` `Properties`; byte arrays via the SDK).

All specified properties must match. SQL actions are not supported on correlation rules.

## SQL filters

Keywords and property names are case-insensitive (`sys.Label` and `sys.label`, or `user.Name`, `Name`, and `NAME` refer to the same property); string *values* stay case-sensitive. `sys.*` reads system properties; `user.*` and bare names read application properties.

Property names can be unquoted (Unicode letters, digits, `_`, not starting with a digit), double-quoted (`"Order Type"`, escaping quotes as `""`), or bracketed (`[Order Type]`, escaping `]` as `]]`). Quote reserved keywords and names containing spaces or punctuation.

Supported expressions:

- **Comparisons:** `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=` using SQL three-valued logic (`UNKNOWN` does not match; ordering incompatible types or booleans yields `UNKNOWN`).
- **Logical:** `AND`, `OR`, `NOT`, parentheses.
- **Arithmetic & string concatenation:** Unary `+`/`-`, binary `*`, `/`, `%`, `+`, `-` with standard precedence and numeric promotion (`long` / `double`, preserving `decimal` when present, promoting overflowing `long` to `double`). `+` concatenates strings when either operand is a string. `NULL`/missing operands and division or modulo by zero safely produce `NULL`.
- **Functions:** `newid()` (new GUID string) and `property(name)` / `p(name)` (dynamic property lookup for `sys.*`, `user.*`, or bare names).
- **Pattern & set checks:** `[NOT] LIKE` (`%`, `_`, optional `ESCAPE '<char>'`), `[NOT] IN (...)`, `IS [NOT] NULL`, and `EXISTS(property)`.
- **Literals:** Single-quoted strings (`''` escapes a quote), finite numbers (including `.5`), `TRUE`, `FALSE`, `NULL`.

Equality compares strings, numbers (exact), booleans, `DateTime`/`DateTimeOffset`, `Guid`, `TimeSpan`, and `Uri`. Ordering applies to strings, numbers, `DateTime`/`DateTimeOffset`, `Guid`, and `TimeSpan`. Unsupported SQL syntax fails with a parse error.

For .NET SDK application properties, routing and routing preview use the same conversions:

- `decimal` uses the [SDK decimal128 encoding](https://github.com/Azure/azure-amqp/blob/v2.7.5/Microsoft.Azure.Amqp/Amqp/Encoding/DecimalEncoding.cs) with a 96-bit coefficient and scale 0–28. Routing recognizes both the pinned 2.7.5 exponent prefix and the standard binary-integer decimal128 prefix for those scales. To keep decimal arithmetic, combine decimal properties with integers or other decimal properties. Mixing in a `double` or `float`, or overflowing decimal arithmetic, uses floating point.
- `DateTimeOffset` (`com.microsoft:datetime-offset`) compares by UTC instant, including sub-millisecond ticks. The SDK sends UTC ticks, so the original offset is unavailable. AMQP timestamps (`DateTime`) have millisecond resolution.
- Decimal32/64, decimal128 values outside that SDK encoding (including non-finite values), and invalid offset tick values remain opaque. They are present and non-null for `EXISTS` and `IS NULL`, but cannot match numeric or date equality or ordering. Unmodified copies retain the original payload.

## SQL actions

Actions consist of semicolon-separated `SET target = expr` and `REMOVE userProperty` clauses (trailing `;` allowed), evaluated in order so later clauses see earlier changes:

- **`SET` targets:** User properties (`user.Name`, bare `Name`, quoted, or bracketed) and writable system properties (`sys.Label` / `sys.Subject`, `sys.CorrelationId`, `sys.To`, `sys.ReplyTo`, `sys.ReplyToSessionId`, `sys.SessionId`, `sys.ContentType`, `sys.MessageId`, `sys.PartitionKey`, `sys.TimeToLive`, and `sys.ScheduledEnqueueTimeUtc`). Setting `sys.ScheduledEnqueueTimeUtc` updates the annotation on the copy without rescheduling subscription delivery. Read-only system properties (`sys.SequenceNumber`, `sys.EnqueuedTimeUtc`, `sys.DeliveryCount`, `sys.Size`, `sys.LockedUntilUtc`) are rejected at parse time.
- **`REMOVE` targets:** User properties only (case-insensitive; removing a missing key is a no-op; `REMOVE sys.*` fails at parse time).
- **Values:** Literals, property references, arithmetic, `+` string concatenation, parentheses, `newid()`, and `property(name)` / `p(name)`.

```sql
SET user.Priority = user.Priority + 1; SET user.Reason = 'retry'
SET "Order Type" = property('source-type'); SET Correlation = newid()
SET sys.Label = 'routed-' + user.Priority; REMOVE user.Temp
```

## SQL parser limits

Both filters and actions enforce a fixed parenthesis nesting depth of **64**, plus configurable limits:

| Environment variable | Default | Allowed range |
| --- | --- | --- |
| `SERVICEBUSLITE_SQL_MAX_LENGTH` | `1024` | `3`–`4096` characters |
| `SERVICEBUSLITE_SQL_MAX_EXPRESSIONS` | `64` | `1`–`256` expressions |

Expression counts include predicates, operators, function calls, and action clauses. Invalid values fail startup. Limits apply across `Config.json`, HTTP administration, persisted rules, and live routing (if existing persisted rules exceed a lowered limit, startup fails without deleting them).
