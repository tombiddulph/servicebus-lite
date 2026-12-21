# Subscription filters

Parsed subscription rules are evaluated independently. A subscription with no configured rules gets the default match-all rule; once it has any rules, only matching configured rules route messages. Matching rules without actions share one unmodified delivery. Each matching rule with an action gets its own message copy and action result.

## SQL filter subset

Keywords are case-insensitive; property names are case-sensitive. `sys.Name` reads system properties. `user.Name` and bare `Name` read application properties.

Supported predicates:

- Comparisons: `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`
- `AND`, `OR`, `NOT`, and parentheses, with SQL three-valued logic (unknown is not a match)
- `LIKE` and `NOT LIKE`: `%` matches any run, `_` matches one character, and `\` escapes the next character
- `[NOT] IN (...)`, `IS [NOT] NULL`, and `EXISTS(property)`
- String, finite numeric, boolean, and `NULL` literals

Arithmetic, functions, subqueries, and other SQL syntax are rejected with a parse error. Filters default to 1024 characters and 64 expressions, with supported ceilings of 4096 characters and 256 expressions; parenthesis nesting is limited to 64.

## SQL action subset

Actions support one or more `SET property = value` clauses separated by semicolons. Targets must be user properties (bare names or `user.Name`). Values may be string, finite numeric, boolean, or `NULL` literals, or a system/user property reference. Missing references set the target to `null`. Actions use the same length and expression limits as filters.

Example:

```sql
SET user.Priority = 1; SET user.Reason = 'retry'
```
