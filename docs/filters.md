# Subscription filters

Subscription rules are evaluated independently. A subscription with no rules
uses the default match-all rule; once any rule is added, only matching rules
route messages. Matching rules without actions share one unmodified delivery.
Each matching rule with an action receives its own message copy and action
result.

## Correlation filters

Correlation filters (`FilterType: "Correlation"`) perform exact matching on
specified properties and ignore unspecified ones:

- **System properties:** `CorrelationId`, `ContentType`, `Label` (`Subject`),
  `MessageId`, `ReplyTo`, `ReplyToSessionId`, `SessionId`, and `To`.
- **Application properties:** exact equality on non-null scalar values (string,
  finite number, or boolean in `Config.json` `Properties`; byte arrays are
  matched byte-for-byte via the SDK).

All specified properties must match. SQL actions are not supported on
correlation rules.

## SQL filter subset

Keywords are case-insensitive; property names are case-sensitive. `sys.Name`
reads system properties; `user.Name` and bare `Name` read application
properties.

Supported predicates:

- Comparisons: `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`
- `AND`, `OR`, `NOT`, and parentheses, using SQL three-valued logic (`UNKNOWN`
  does not match)
- `LIKE` and `NOT LIKE`: `%` matches any sequence, `_` matches one character,
  and `\` escapes the next character
- `[NOT] IN (...)`, `IS [NOT] NULL`, and `EXISTS(property)`
- String, finite numeric, boolean, and `NULL` literals

Arithmetic, functions, subqueries, and other SQL syntax fail with a parse error.

## SQL action subset

Actions support one or more `SET property = value` clauses separated by
semicolons. Targets must be user properties (`user.Name` or bare `Name`). Values
may be string, finite numeric, boolean, or `NULL` literals, or a system/user
property reference (missing references set the target to `null`).

```sql
SET user.Priority = 1; SET user.Reason = 'retry'
```

## SQL parser limits

Both SQL filters and SQL actions enforce startup parser limits, plus a fixed
parenthesis nesting depth of **64**:

| Environment variable | Default | Allowed range |
|---|---|---|
| `SERVICEBUSLITE_SQL_MAX_LENGTH` | `1024` | `3`–`4096` characters |
| `SERVICEBUSLITE_SQL_MAX_EXPRESSIONS` | `64` | `1`–`256` expressions |

Values must be positive decimal integers; invalid values fail startup with the
variable name and allowed range. Limits apply uniformly to `Config.json` rules,
HTTP administration, persisted-rule reload, and live subscription routing. If
existing persisted rules exceed a newly lowered limit, startup fails without
removing them.
