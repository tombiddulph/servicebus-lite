# Interpreting forwarding previews

Recursive routing preview follows the supplied synthetic message through the
current forwarding topology. Downstream rules see the properties produced by
upstream rule actions. A `NoMatch` hop with no subscriptions identifies an empty
topic; otherwise it means only that no subscription matched **this message**.
It does not prove that the filters are contradictory or that the subscription
is unreachable. Final deliveries can include other branches for the same input.

Recursive preview in Explorer and the read-only MCP `preview_routing` tool also
performs separate static forwarding analysis. A `Contradiction` proves that
the **particular rule path shown** cannot match, not that the destination is
unreachable by every path. `EmptyTopic` identifies a topic without subscriptions.
`Unknown` means an expression or action is outside the proof subset; it is not a
failure or a proof of reachability. The output lists the forwarding path and
the relevant rule expressions. The example message's final deliveries and
rule matches remain a separate result, so a direct route can still deliver
when another path is contradictory.

The proof subset is deliberately narrow: application properties (unqualified or
`user.` scoped), string literals, `property = 'value'`, `property IN ('a',
'b')`, and conjunctions of those predicates with `AND`. String comparisons are
ordinal. To avoid false proofs when a message contains differently cased keys,
constraints only combine property names with identical spelling. A single
`SET property = 'value'` action updates the constraint for
subsequent hops. Other filter types, expressions, and actions are unknown;
this includes system properties, numeric comparisons, `OR`, and multiple
action statements. Rule paths are analysed independently, including rules
that do not match the supplied example.

Both preview and static analysis are bounded. Inspect `Truncated`, limit issues,
and `AnalysisTruncated` before drawing conclusions about missing branches.
Analysis has independent depth, hop, rule and branch limits using the same
configured ceilings as recursive preview. The result uses a current topology
snapshot, neither publishes messages nor edits rules, and cannot predict
messages published by consumers.
