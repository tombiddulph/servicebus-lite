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

Keywords are case-insensitive, and so are property names: `sys.Label` and
`sys.label` (or `user.Name`, `Name`, and `NAME`) read the same property. String
*values* stay case-sensitive. `sys.*` reads system properties; `user.*` and bare
names read application properties.

Property names may be unquoted (Unicode letters, digits, and `_`, not starting
with a digit), double-quoted (`"Order Type"`, with `""` for a literal quote), or
bracket-delimited (`[Order Type]`, with `]]` for a literal `]`). Quoting is
required for names that are reserved keywords, contain spaces or punctuation, or
are otherwise not regular identifiers.

Supported predicates:

- Comparisons: `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, using SQL three-valued
  logic (`UNKNOWN` does not match). Ordering on incompatible types or on
  booleans is `UNKNOWN`.
- `AND`, `OR`, `NOT`, and parentheses.
- `LIKE` and `NOT LIKE`: `%` matches any sequence and `_` matches one character.
  An optional `ESCAPE '<char>'` makes the following character literal, so `\_`
  matches a literal underscore; without `ESCAPE`, `\` is an ordinary character.
- `[NOT] IN (...)`, `IS [NOT] NULL`, and `EXISTS(property)`.
- Literals: single-quoted strings (`''` escapes a quote), finite numeric values
  with an optional unary `+`/`-` sign (including leading-dot decimals such as
  `.5`), `TRUE`, `FALSE`, and `NULL`.

Equality compares strings, numbers (exactly, without lossy rounding), booleans,
`DateTime`/`DateTimeOffset`, `Guid`, `TimeSpan`, and `Uri` values; ordering
applies to strings, numbers, `DateTime`/`DateTimeOffset`, `Guid`, and `TimeSpan`.

Arithmetic, functions, subqueries, and other SQL syntax fail with a parse error.

## SQL action subset

Actions support one or more `SET property = value` clauses separated by
semicolons. Targets must be user properties (`user.Name` or bare `Name`); the
same identifier rules apply, including quoted and bracket-delimited names.
Values may be string, signed finite numeric, boolean, or `NULL` literals, or a
system/user property reference (missing references set the target to `null`).

Clauses are evaluated in order, so later clauses observe values written by
earlier ones. Property names on both sides match case-insensitively: a `SET`
updates an existing property in place instead of adding a second key.

```sql
SET user.Priority = 1; SET user.Reason = 'retry'
SET "Order Type" = user.priority; SET Retry = -1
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
