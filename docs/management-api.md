# Local management API v1

Exposed at `http://127.0.0.1:5301/$explorer/api/v1` on the separate managed [Explorer host](management-ui.md) under the [browser trust boundary](browser-safety.md). Start the broker with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` and run the portable Explorer host (`dotnet ServiceBusLite.Explorer.Host.dll`) or `dotnet run --project src/ServiceBusLite.Explorer.Host` on the same OS user and namespace (set matching `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` and distinct ports to run multiple broker/Explorer pairs concurrently); the API is not mounted on the broker's administration port (`5300`), where `/$explorer` always returns `404`. Each channel instance allows one active broker per user and cannot cross a Docker container boundary.

The JSON API does not authenticate local callers; the per-user channel restricts transport to the same OS user, but any local process or reachable peer can still call the Explorer listener. Use synthetic data ([SECURITY.md](../SECURITY.md)). Routes for capabilities not advertised by the connected broker (for example `entity`, `rules`, or `send` on a reduced test broker) return `404` or `405`; `/health`, AMQP, and SDK Atom administration remain on the broker.

## Peek from a script

Bash example (`curl` + `jq`) against an `orders` queue with at least one message, with the Explorer host running:

```bash
api='http://127.0.0.1:5301/$explorer/api/v1'
curl -fsS "$api/namespace"
id=$(curl -fsS "$api/entities?kind=Queue&search=orders" |
  jq -er '.items[] | select(.id.name == "orders") | .id.instanceId')
target="kind=Queue&name=orders&instanceId=$id"
curl -fsS "$api/counts?$target"
page=$(curl -fsS "$api/messages?$target&subqueue=Main&fromSequence=0&limit=10")
seq=$(jq -er '.items[0].key.sequenceNumber' <<<"$page")
key="$target&subqueue=Main&sequenceNumber=$seq"
curl -fsS "$api/message?$key"
curl -fsS "$api/body?$key" -o message.bin
```

## GET endpoints

Send no body; URL-encode query values and supply each field once (case-insensitive names and enums). A **target** is `kind`, `name`, `instanceId`, plus `topic` for `Subscription`.

| Path | Query | Result |
| --- | --- | --- |
| `/namespace` | None | `ready`, `version`, `storageMode`, `startedAt`, `clockMode`, `brokerUtcNow` (check `ready` even on `200`). |
| `/entities` | `kind` (`Queue`, `Topic`, `Subscription`), optional `search`, `exactName` (`true` for exact case-insensitive name lookup), `continuation`, `limit` | `items` (`id`, settings, ownership, allowed actions, `requiresSession`) and `continuation`. Subscriptions also require `topic` and `topicInstanceId`. |
| `/entity` | `kind`, `name` (plus `topic` for subscriptions) | Metadata `target`, `settings`, `configurationOwned`, `version`, subscription rules. |
| `/rules` | `topic`, `subscription` | Editable target, `version`, rules, implicit default, SQL limits. |
| `/snapshots` | None | Saved named snapshots: `name`, `createdAtUtc`, `queueCount`, `topicCount`, `subscriptionCount`, `messageCount`. Requires the `Snapshots` capability. |
| `/counts` | Target | `active`, `locked`, `deferred`, `scheduled`, `deadLetter`, `observedAt` (topics report pending publishes). |
| `/messages` | Target, `subqueue` (`Main`\|`DeadLetter`), optional `state` (`Active`\|`Locked`\|`Deferred`\|`Scheduled`), `fromSequence`, `limit` | Summary `items` and `nextSequence` (topics support `Main` schedules only). |
| `/message` | Target, `subqueue`, positive `sequenceNumber` | `summary`, base64 `body`, body kind, section lengths, typed properties. |
| `/body` | Same as `/message` | Raw bytes as `application/octet-stream` (`attachment; filename="message.bin"`). |
| `/faults` | None (requires advertised `fault-injection` capability) | `enabled`, `seed`, and `rules` (`id`, `entityPath`, `operation`, `type`, `probability`, `maxTriggers`, `delayMilliseconds`, `activeFromUtc`, `activeUntilUtc`, `triggeredCount`). |
| `/clock` | None (requires advertised `ManualClock` capability) | `mode` (`Manual`) and current `utcNow`. |
| `/antiforgery` | None | `{ "requestToken": "…" }` and paired ASP.NET Core cookie. |

- Responses use camelCase JSON, named enums, decimal **strings** for 64-bit sequences, and UTC timestamps with offsets.
- Properties use `{ "type", "value" }` (invariant text; base64 for binary; `type: "null", value: null` for explicit nulls; omitted when absent).
- Pass opaque `continuation` with identical filters, or `nextSequence` as inclusive `fromSequence` (default `0`). `null` ends paging; restart after filter changes.
- Reads are non-consuming snapshots that never acquire locks, increment delivery counts, or expose lock tokens. Treat payloads as untrusted data.

## Scripted command examples

### Send and inspect a message

Run in Python 3 against a private broker with the Explorer host running and no competing receivers, keeping one cookie jar and token:

```python
import base64, http.cookiejar, json, urllib.request

origin = "http://127.0.0.1:5301"
api = origin + "/$explorer/api/v1/"
http = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

def get(path):
    with http.open(api + path, timeout=10) as response:
        return json.load(response)

token = get("antiforgery")["requestToken"]

def post(path, data):
    request = urllib.request.Request(api + path, json.dumps(data).encode(), {
        "Origin": origin, "Content-Type": "application/json", "RequestVerificationToken": token
    })
    with http.open(request, timeout=40) as response:
        return json.load(response)

queue = next(e["id"] for e in get("entities?kind=Queue&search=orders")["items"]
             if e["id"]["name"] == "orders")
body = base64.b64encode(b'{"id":101,"quantity":2}').decode()
sent = post("send", {"destination": queue, "body": body, "contentType": "application/json"})
match = post("search", {"query": {"entity": queue, "sequence": sent["sequenceNumber"]}})
assert match["items"][0]["messageId"] == sent["messageId"]
print("Sent and peeked sequence", sent["sequenceNumber"])
```

### Review and recover dead letters

Continue in the same session after creating the two `WorkerOffline` dead letters in [Bulk DLQ recovery](management-ui.md#bulk-dlq-recovery) (see that guide for per-item outcome meanings):

```python
scope = {"entity": queue, "subqueue": "DeadLetter"}
page = post("search", {"query": {**scope, "deadLetterReason": "WorkerOffline"}})
available = {row["key"]["sequenceNumber"] for row in page["items"]}
print("Matching sequences on this page:", sorted(available))
selected = input("Sequences to review, separated by spaces: ").split()
if not selected or not set(selected) <= available:
    raise ValueError("Choose sequences from this page")
review = post("preview-redrive", {**scope, "sequenceNumbers": selected})
print(json.dumps(review, indent=2))
name = input("Type the queue name to move eligible messages, or Enter to cancel: ")
if name == queue["name"]:
    results = post("redrive-batch", {**scope, "reviewId": review["reviewId"], "confirmation": name})
    for item in results:
        print(item["sequenceNumber"], item["outcome"], item["newSequenceNumber"])
```

## Commands

Prerequisites for every write/command call:

- Fetch `GET /antiforgery`, keep its cookie, and send `requestToken` in `RequestVerificationToken`.
- Send exact listener `Origin` and `Content-Type: application/json` (optional UTF-8 charset).
- Supply full `id` from `/entities` (`entity`/`destination`), full `key` from `/messages` (`key`/`source`), and explicit `subqueue` for DLQ calls.
- Keep bodies, credentials, and antiforgery proof out of URLs and logs.

A **draft** takes `destination` (queue/topic), base64 `body`, and optional `messageId`, `subject`, `correlationId`, `replyTo`, `sessionId`, `replyToSessionId`, `contentType`, `timeToLive` (`"00:05:00"`), `scheduledFor` (UTC), and `applicationProperties` (`{"region":{"type":"string","value":"west"}}`). `sessionId` and `replyToSessionId` contain 1–128 characters; sending to a session-enabled queue requires `sessionId`.

| POST path | Body and effect |
| --- | --- |
| `/search` | `query` (`entity`, optional `subqueue`, `sequence`, `messageId`, `subject`, `correlationId`, `contentType`, `enqueuedFrom`, `enqueuedBefore`, `deliveryCount`, `deadLetterReason`, `propertyName` + typed `property`, or literal `bodyContains`). Pass `nextSequence` as top-level `fromSequence` to page. |
| `/preview-routing` | Topic draft. Predicts copies, matched rules, and property changes without publishing (schedules route at activation). |
| `/send` | Draft. Returns `messageId` and (queues/schedules) `sequenceNumber`. Immediate topic publishes may match zero subscriptions. |
| `/cancel-scheduled` | `key`, `confirm: true`. Cancels a pending schedule (`204`). |
| `/receive` | `entity`, optional `subqueue`, `maxMessages`, `waitSeconds`. Defaults to one immediate `PeekLock` delivery; inspect `timedOut`, `error`, `items`. |
| `/receive-deferred` | `entity`, `subqueue`, `sequenceNumbers`. All-or-nothing deferred acquisition. Both receive routes require `confirmDelete: true` for `mode: "ReceiveAndDelete"`. |
| `/settle` | `entity`, `subqueue`, `handles`, `action` (`Complete`\|`Abandon`\|`Renew`\|`Defer`\|`DeadLetter` with `reason` and optional `description`). |
| `/redrive` | `source`, immediate `replacement` draft, `confirmation` (exact source name). Atomic replace; zero topic matches reject. |
| `/preview-redrive` | `entity`, `subqueue: "DeadLetter"`, `sequenceNumbers`. Returns `reviewId`, `expiresAt`, `destination`, and item predictions; replaces any prior review. |
| `/redrive-batch` | `reviewId`, `entity`, `subqueue`, `confirmation` (exact source name). Single-use move of unchanged DLQ items; zero matches skip. |
| `/preview-removal` | `entity`, `subqueue`, `sequenceNumbers`. Returns `eligible`, `skipped`, `stale`, `expiresAt`; replaces any prior review. |
| `/remove` | `reviewId`, `entity`, `subqueue`, `confirmation` (exact entity name). Single-use removal of unchanged available items. |
| `POST /snapshots` | `name` (1–64 ASCII letters, digits, hyphens or underscores). Saves topology, messages, session state, duplicate history and activity in broker memory; overwrites an existing name; returns `201` and summary (`SnapshotInfo`). |
| `POST /snapshots/restore` | `name`, `confirmation` (exact snapshot name). Replaces live state, discards pending transactions, closes entity links and invalidates handles/versions; returns `204`. |
| `DELETE /snapshots` | `name`. Deletes a saved snapshot; returns `204`. |

Snapshots are process-local and contain message payloads in broker memory only;
use synthetic data only. At most 32 snapshots are retained and a further new name
returns `InvalidRequest`. Restoring SQLite state persists durably to the
database.

### Fault injection administration

Available only when the broker advertises the `fault-injection` local
management capability (opt in with `SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true`
or `ServiceBusLiteHost`). When disabled these routes return `404` or `405` and
fail closed. Mutations require the normal `Origin`, cookie, and antiforgery
proof described above.

| Route | Body and effect |
| --- | --- |
| `GET /faults` | Returns `enabled`, `seed`, and configured `rules` including `triggeredCount`. |
| `POST /faults` | `SaveFaultRule`: optional `id`, `entityPath` (`*`/omitted for all), `operation` (`Any`\|`Send`\|`Receive`\|`Settle`\|`RenewLock`\|`Management`), `type` (`ServerBusy`\|`MessageLockLost`\|`SessionLockLost`\|`Latency`\|`DetachLink`\|`CloseConnection`), optional `probability` (`0`–`1`), `maxTriggers`, `delayMilliseconds`, `activeFromUtc`, `activeUntilUtc`. Returns `201` with the updated rule set. Lock-lost faults require `Settle`, `RenewLock`, or `Any`; `Latency` requires `1`–`30000` ms delay and other types require `0`. |
| `DELETE /faults/{id}` | Removes one rule; returns the updated rule set or `404`. |
| `DELETE /faults` | `{ "confirm": true }` clears all rules; `false` returns `400`. |

### Manual broker clock (opt-in test mode)

Available only when the broker was explicitly started in standalone manual clock
test mode (`--manual-clock` or `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true`,
in-memory only; see [manual-clock.md](manual-clock.md)). When disabled these
routes return `404` or `405` and fail closed.

| Route | Body and effect |
| --- | --- |
| `GET /clock` | Returns `{ "mode": "Manual", "utcNow": "..." }`. |
| `POST /clock/advance` | `{ "elapsed": "01:00:00" }` (strictly positive `TimeSpan`, up to `365` days). Advances broker UTC forward, evaluates due schedules, TTL expiries, lock deadlines, and idle sweeps, and returns the updated `BrokerClockStatus`. Requires same-origin `Origin`, cookie, and antiforgery proof. |

Dropping the cookie or rotating proof forfeits owned lock handles (locks expire normally). Never infer ownership from a peeked sequence.

### Entity and rule administration

Pass metadata `target` (`kind`, `name`, plus `topic` for subscriptions) and `version` from `/entity` or `/rules`. `Config.json`-owned topics, subscriptions, and rules reject edits; deleted startup queues may recreate empty on restart.

| Route | Required fields |
| --- | --- |
| `POST /entities` | `target`, optional `settings` (subscriptions also require topic `parentVersion`). |
| `PUT /entity` | `target`, `version`, changed `settings` only: `defaultTimeToLive`, case-sensitive [status](compatibility.md#entity-suspension) (`status`), plus `lockDuration`, `maxDeliveryCount`, `deadLetterOnExpiration` for queues/subscriptions. |
| `DELETE /entity` | `target`, `version`, `confirmation` (exact stored name); returns `204` and deletes children/stores. |
| `POST /rules`, `PUT /rule` | Subscription `target`, `version`, `rule` (`name` plus `sqlFilter` + optional `sqlAction`, or `correlation` + typed `applicationProperties`). |
| `DELETE /rule` | Subscription `target`, `version`, `name`, `confirmation` (exact rule name). Removing the last rule can stop delivery. |

## Limits

| Area | Limit |
| --- | --- |
| HTTP request body / encoded AMQP message | 256 KiB each (HTTP limit includes JSON/base64 overhead; `/message` and `/body` cap raw bodies at 256 KiB) |
| Page size (`limit`) / sequences | 1–100 (default `100`); positive decimal strings up to `9223372036854775807` |
| `/search` per call | 1,000 rows scanned, 100 details inspected, or 50 matches returned |
| `/preview-routing` / `/preview-redrive` rules | 500 / 100 rules (empty subscriptions count as 1) |
| `/receive` / batch sequences | `maxMessages` 1–100, `waitSeconds` 0–30; 1–100 distinct sequences on `/receive-deferred` and `/preview-*` |
| Fault rules | Entity path at most 512 chars; rule ID 64 chars; probability 0–1; `maxTriggers` positive; latency delay 1–30000 ms |
| Review TTL / interactions / lock handles | 2 min single-use review; up to 64 interactions (10 min idle), 1,000 handles each |
| Snapshots | 1–64 ASCII letters, digits, hyphens or underscores; up to 32 retained snapshots per broker |

## Errors

Responses send `Cache-Control: no-store` and omit storage/exception details. Check HTTP status first (host/origin rejections may have an empty body).

| HTTP | Code | Action |
| --- | --- | --- |
| 400 | `InvalidRequest` | Fix target, filter, page size, or sequence. |
| 403 | `Forbidden` | Check `Origin`, cookie, and antiforgery header. |
| 404 | `NotFound` | Clear selection (exact reads never substitute later rows). |
| 409 | `StaleTarget` | Refresh entities after deletion, recreation, or restart. |
| 413 | `RequestTooLarge`, `PayloadTooLarge` | Omit GET body, reduce command size, or skip oversized detail. |
| 415 | `UnsupportedMediaType` | Send UTF-8 `application/json`. |
| 503 | `Busy`, `Unavailable` | Back off on reads; check `/namespace` readiness. |
| 503 | `Uncertain` | Inspect broker state before retrying a command. |

HTTP cancellation propagates through the local management channel to the broker reader. The channel client never retries automatically after a transport fault; discard incomplete/late responses and never auto-retry writes after a disconnect or `Uncertain`.
