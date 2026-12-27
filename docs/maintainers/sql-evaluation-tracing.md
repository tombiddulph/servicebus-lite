# SQL evaluation tracing

`SqlFilter.Explain` evaluates a filter once and returns its three-valued result
along with up to 64 comparison observations. Observations contain property
names, the operator, the result, and, where applicable, a reason. They do not
contain operand values. A truncated trace does not change the filter result.
The logical operators evaluate both operands, as in normal broker routing.

`SubscriptionRouter.Preview(..., explain: true)` uses that same evaluation
to decide whether each SQL rule matches, rather than evaluating the filter a
second time. The default remains an unexplained preview.

Predicate observations are emitted in evaluation order with expression offsets,
including logical operators and non-comparison predicates. Property reads are
reported as present, null, or missing, without values. A computed operand that
cannot be resolved is reported as unknown rather than attributing the failure
to a missing property. Both operands of AND and OR are evaluated. The recursive
preview records the upstream actions on the path to each downstream topic.
