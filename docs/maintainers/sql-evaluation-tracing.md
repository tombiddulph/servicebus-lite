# SQL evaluation tracing (partial)

`SqlFilter.Explain` evaluates a filter once and returns its three-valued result
along with up to 64 comparison observations. Observations contain property
names, the operator, the result, and, where applicable, a reason. They do not
contain operand values. A truncated trace does not change the filter result.
The logical operators evaluate both operands, as in normal broker routing.

`SubscriptionRouter.Preview(..., explain: true)` uses that same evaluation
to decide whether each SQL rule matches, rather than evaluating the filter a
second time. The default remains an unexplained preview.

This is infrastructure for issue #172, **not a complete user-facing routing
explanation**. Only comparison operators are observed; other predicates,
logical structure, action provenance, recursive management previews, Explorer,
and MCP are not yet covered. A computed operand that cannot be resolved is
reported as unknown rather than attributing the failure to a missing property.
