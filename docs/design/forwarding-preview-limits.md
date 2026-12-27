# Interpreting forwarding previews

Recursive routing preview follows the supplied synthetic message through the
current forwarding topology. Downstream rules see the properties produced by
upstream rule actions. A `NoMatch` hop with no subscriptions identifies an empty
topic; otherwise it means only that no subscription matched **this message**.
It does not prove that the filters are contradictory or that the subscription
is unreachable. Final deliveries can include other branches for the same input.

Preview is bounded: inspect `Truncated` and limit issues before drawing
conclusions about missing branches. It neither publishes messages nor edits
rules, and cannot predict messages published by consumers. Static detection of
disjoint filters and classification of unsupported expressions are not yet
implemented.
