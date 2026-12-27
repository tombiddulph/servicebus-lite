# Messaging dependencies

In [Explorer](management-ui.md), open **Dependencies** to see configured topic-to-subscription and forwarding routes alongside currently attached AMQP senders and receivers.

## Reading the view

- **Dashed lines** show configured routes (not evidence of traffic).
- **Solid lines** show currently attached AMQP data links. "Recent activity" means the broker observed a send or delivery attempt on that link in the last five minutes. Control links are excluded, and polling consumers may have no attached link between polls.
- **Filter and table:** The filter applies to both the graph and its accessible table, which shows receiver counts, session requirements, and available link credit where reported.
- **Refresh:** Refreshes every five seconds while open, plus a manual refresh button. On failure (such as a broker restart), the view clears stale data and retries on the next tick.

## Client display labels

Clients are anonymous by default. To label a connection in the graph, set the client's AMQP container ID to `sbl-display:<label>` (for example `sbl-display:sorting-worker`):

- Labels must be `1–32` ASCII letters, digits, hyphens, or underscores; other values are ignored.
- Use non-sensitive labels only — never include credentials, personal data, or network addresses.
- Explorer appends a run-local connection number so multiple connections with the same label remain distinct. Raw container IDs, endpoints, credentials, and message bodies are never displayed.

## Limits

The view shows at most **100** matching paths and **100** matching entities (collecting up to 500 matches and scanning up to 5,000 entities for forwarding targets and 5,000 topics for subscriptions). A partial-snapshot notice appears if any limit is reached — narrow the filter or browse via the entity list.
