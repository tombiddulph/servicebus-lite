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

Supported expressions and predicates:

- Comparisons: `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, using SQL three-valued
  logic (`UNKNOWN` does not match). Ordering on incompatible types or on
  booleans is `UNKNOWN`.
- Logical: `AND`, `OR`, `NOT`, and parentheses.
- Arithmetic: unary `+` / `-`, binary `*`, `/`, `%`, `+`, `-` with standard
  precedence (parentheses > unary `+/-` > `* / %` > `+ -` > comparisons),
  Azure-style numeric promotion (`long` / `double`, preserving `decimal` when
  a decimal operand is present, promoting overflowing `long` operations to
  `double`), and string concatenation with `+` when either operand is a string.
  Missing or `NULL` operands propagate `NULL`; division or modulo by zero and
  non-finite results evaluate safely to `NULL`/`UNKNOWN` without throwing.
- Functions:
  - `newid()` — returns a new GUID string (`Guid.NewGuid().ToString()`).
  - `property(name)` (and alias `p(name)`) — evaluates `name` as a string
    expression and resolves `sys.*`, `user.*`, or bare user properties
    dynamically.
- `LIKE` and `NOT LIKE`: `%` matches any sequence and `_` matches one character.
  An optional `ESCAPE '<char>'` makes the following character literal, so `\_`
  matches a literal underscore; without `ESCAPE`, `\` is an ordinary character.
  Patterns and escape expressions may be computed expressions.
- `[NOT] IN (...)`, `IS [NOT] NULL`, and `EXISTS(property)`.
- Literals: single-quoted strings (`''` escapes a quote), finite numeric values
  with an optional unary `+`/`-` sign (including leading-dot decimals such as
  `.5`), `TRUE`, `FALSE`, and `NULL`.

Equality compares strings, numbers (exactly, without lossy rounding), booleans,
`DateTime`/`DateTimeOffset`, `Guid`, `TimeSpan`, and `Uri` values; ordering
applies to strings, numbers, `DateTime`/`DateTimeOffset`, `Guid`, and `TimeSpan`.

Subqueries, unknown functions, and other SQL syntax fail with a parse error.

## SQL action subset

Actions support one or more `SET target = expr` or `REMOVE userProperty` clauses
separated by semicolons (a trailing `;` is allowed).

- `SET` targets:
  - User properties (`user.Name`, bare `Name`, quoted, or bracket-delimited).
  - Writable system properties: `sys.Label` / `sys.Subject` (kept in sync),
    `sys.CorrelationId`, `sys.To`, `sys.ReplyTo`, `sys.ReplyToSessionId`,
    `sys.SessionId`, `sys.ContentType`, `sys.MessageId`, `sys.PartitionKey`,
    `sys.TimeToLive` (`TimeSpan`, standard .NET or ISO-8601 duration strings),
    and `sys.ScheduledEnqueueTimeUtc` (`DateTime`, `DateTimeOffset`, or ISO-8601
    timestamp strings). Setting a writable `sys.*` property rewrites the
    corresponding AMQP header, message-annotation, or properties section on the
    routed copy without modifying untouched sections or sibling copies.
    `sys.ScheduledEnqueueTimeUtc` updates the message annotation on the copy
    without rescheduling subscription delivery.
  - Read-only system properties (such as `sys.SequenceNumber`,
    `sys.EnqueuedTimeUtc`, `sys.DeliveryCount`, `sys.Size`, and
    `sys.LockedUntilUtc`) are rejected at parse time.
- `REMOVE` targets user properties only (`REMOVE propName`, `REMOVE user.propName`,
  quoted, or bracket-delimited). Removing a missing property is a no-op;
  `REMOVE sys.*` is rejected at parse time.
- Values support literals, system/user property references, arithmetic, string
  concatenation with `+`, parentheses, `newid()`, and `property(name)` /
  `p(name)`. Missing references, `NULL` propagation, and division/modulo by zero
  evaluate to `null`.

Clauses are evaluated in order, so later clauses observe values written or
removed by earlier ones. Property names on both sides match case-insensitively:
a `SET` updates an existing property in place instead of adding a second key,
and `REMOVE` deletes matching keys case-insensitively.

```sql
SET user.Priority = user.Priority + 1; SET user.Reason = 'retry'
SET "Order Type" = property('source-type'); SET Correlation = newid()
SET sys.Label = 'routed-' + user.Priority; REMOVE user.Temp
```

## SQL parser limits

Both SQL filters and SQL actions enforce startup parser limits, plus a fixed
parenthesis nesting depth of **64**:

| Environment variable | Default | Allowed range |
|---|---|---|
| `SERVICEBUSLITE_SQL_MAX_LENGTH` | `1024` | `3`–`4096` characters |
| `SERVICEBUSLITE_SQL_MAX_EXPRESSIONS` | `64` | `1`–`256` expressions |

Expression counts include predicates, logical operators, arithmetic operators,
function calls, and action clauses. Values must be positive decimal integers;
invalid values fail startup with the variable name and allowed range. Limits
apply uniformly to `Config.json` rules, HTTP administration, persisted-rule
reload, and live subscription routing. If existing persisted rules exceed a
newly lowered limit, startup fails without removing them.
