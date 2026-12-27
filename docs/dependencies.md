# Messaging dependencies

In Explorer, select **Dependencies** to inspect configured topic-to-subscription and forwarding paths alongside currently attached AMQP senders and receivers. The filter applies to the paths graph and its equivalent table. The entity table includes receiver counts, session requirements and available credit where the broker reports them. Use the entity list for complete namespace browsing.

Dashed paths are configuration, not evidence of traffic. Solid paths represent attached data links; “recent activity” means the broker observed a delivery or send attempt on that link in the last five minutes. Neither an attachment nor activity proves that an application processed a message successfully. Polling consumers may have no attached link between polls. Control links are excluded. The display refreshes every five seconds while the page is open and also has a manual refresh button.

Clients are shown using anonymous, broker-run-local connection identifiers. Multiple connections remain distinct even when their container identifiers match. The view does not display network endpoints, credentials, container IDs or message bodies. It does not currently support client-supplied display labels.

The view scans at most 500 entities and displays at most 100 matching paths and 100 matching entities. A partial-snapshot notice appears when the broker or scan limit is reached. Filtering operates on the scanned snapshot, not the entire namespace; use the entity list to browse beyond the scan limit. Link credit and session details may be unavailable. Each refresh opens a fresh read-only management connection, so the view retries after a broker restart. It clears its previous data on refresh failure rather than presenting stale attachments as live.
