# Local management API v1

The local JSON API is served at `http://127.0.0.1:5301/$explorer/api/v1` by the separate [Explorer host](management-ui.md) (never on the broker's port `5300`). It enforces the [browser trust boundary](browser-safety.md) and is unauthenticated for local callers. Routes for capabilities not advertised by the connected broker return `404` or `405`.

## Peek from a script

With the Explorer host running and at least one message in `orders`:

**Bash**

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

**PowerShell**

```pwsh
$api = 'http://127.0.0.1:5301/$explorer/api/v1'
Invoke-RestMethod "$api/namespace"
$entities = Invoke-RestMethod "$api/entities?kind=Queue&search=orders"
$id = ($entities.items | Where-Object { $_.id.name -eq 'orders' } | Select-Object -First 1).id.instanceId
$target = "kind=Queue&name=orders&instanceId=$id"
Invoke-RestMethod "$api/counts?$target"
$page = Invoke-RestMethod "$api/messages?$target&subqueue=Main&fromSequence=0&limit=10"
$seq = $page.items[0].key.sequenceNumber
$key = "$target&subqueue=Main&sequenceNumber=$seq"
Invoke-RestMethod "$api/message?$key"
Invoke-WebRequest "$api/body?$key" -OutFile message.bin
```

## GET endpoints

Send no request body, URL-encode query values, and supply each field once. A **target** is `kind`, `name`, and `instanceId` (plus `topic` for `Subscription`).

| Path | Query | Result |
| --- | --- | --- |
| `/namespace` | None | `ready`, `version`, `storageMode`, `startedAt`, `clockMode`, `brokerUtcNow` (check `ready` even on `200`). |
| `/entities` | `kind` (`Queue`, `Topic`, `Subscription`), optional `search`, `exactName`, `continuation`, `limit` | `items` (`id`, settings, ownership, allowed actions, `requiresSession`) and `continuation`. Subscriptions also require `topic` and `topicInstanceId`. |
| `/entity` | `kind`, `name` (plus `topic` for subscriptions) | Metadata `target`, `settings`, `configurationOwned`, `version`, subscription rules. |
| `/rules` | `topic`, `subscription` | Editable target, `version`, rules, implicit default, SQL limits. |
| `/snapshots` | None (`Snapshots` capability) | Saved snapshots: `name`, `createdAtUtc`, `queueCount`, `topicCount`, `subscriptionCount`, `messageCount`. |
| `/counts` | Target | `active`, `locked`, `deferred`, `scheduled`, `deadLetter`, `observedAt`. |
| `/messages` | Target, `subqueue` (`Main`\|`DeadLetter`), optional `state` (`Active`\|`Locked`\|`Deferred`\|`Scheduled`), `fromSequence`, `limit` | Summary `items` and `nextSequence` (topics support `Main` schedules only). |
| `/message` | Target, `subqueue`, positive `sequenceNumber` | `summary`, base64 `body`, body kind, section lengths, typed properties. |
| `/body` | Same as `/message` | Raw bytes as `application/octet-stream` (`attachment; filename="message.bin"`). |
| `/faults` | None (`fault-injection` capability) | `enabled`, `seed`, and `rules` (including `triggeredCount`). |
| `/clock` | None (`ManualClock` capability) | `mode` (`Manual`), `utcNow`, and next deadlines. |
| `/antiforgery` | None | `{ "requestToken": "…" }` and paired ASP.NET Core cookie. |

- Responses use camelCase JSON, named enums, decimal **strings** for 64-bit sequences, and UTC timestamps with offsets.
- Properties use `{ "type", "value" }` (base64 for binary; `type: "null", value: null` for explicit nulls).
- Pass `continuation` with identical filters, or `nextSequence` as inclusive `fromSequence` (default `0`). `null` ends paging.
- Reads never acquire locks, increment delivery counts, or expose lock tokens.

## Scripted command examples

### Send and inspect a message

Run in Python 3 with the Explorer host running, keeping one cookie jar and antiforgery token:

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

Continue in the same session to review and move `WorkerOffline` dead letters (see [Bulk DLQ recovery](management-ui.md#bulk-dlq-recovery)):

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

Every write/command call requires:

- `GET /antiforgery` cookie plus its `requestToken` in `RequestVerificationToken`.
- Exact listener `Origin` header and `Content-Type: application/json`.
- Full `id` from `/entities` (`entity`/`destination`), full `key` from `/messages` (`key`/`source`), and explicit `subqueue` for DLQ calls.

A **draft** takes `destination`, base64 `body`, and optional `messageId`, `subject`, `correlationId`, `replyTo`, `sessionId` (`1–128` chars; required for session queues), `replyToSessionId`, `contentType`, `timeToLive` (`"00:05:00"`), `scheduledFor` (UTC), and `applicationProperties` (`{"region":{"type":"string","value":"west"}}`).

| Route | Body and effect |
| --- | --- |
| `POST /search` | `query` (`entity`, optional `subqueue`, `sequence`, `messageId`, `subject`, `correlationId`, `contentType`, `enqueuedFrom`, `enqueuedBefore`, `deliveryCount`, `deadLetterReason`, `propertyName` + typed `property`, or literal `bodyContains`). Pass `nextSequence` as top-level `fromSequence` to page. |
| `POST /preview-routing` | Topic draft. Predicts copies, matched rules, and property changes without publishing. |
| `POST /send` | Draft. Returns `messageId` and (queues/schedules) `sequenceNumber`. |
| `POST /cancel-scheduled` | `key`, `confirm: true`. Cancels a pending schedule (`204`). |
| `POST /receive` | `entity`, optional `subqueue`, `maxMessages`, `waitSeconds`. Defaults to one immediate `PeekLock` delivery. |
| `POST /receive-deferred` | `entity`, `subqueue`, `sequenceNumbers`. All-or-nothing deferred acquisition. Both receive routes require `confirmDelete: true` for `mode: "ReceiveAndDelete"`. |
| `POST /settle` | `entity`, `subqueue`, `handles`, `action` (`Complete`\|`Abandon`\|`Renew`\|`Defer`\|`DeadLetter` with `reason` and optional `description`). |
| `POST /redrive` | `source`, immediate `replacement` draft, `confirmation` (exact source name). Atomic replace; zero topic matches reject. |
| `POST /preview-redrive` | `entity`, `subqueue: "DeadLetter"`, `sequenceNumbers`. Returns `reviewId`, `expiresAt`, `destination`, and item predictions. |
| `POST /redrive-batch` | `reviewId`, `entity`, `subqueue`, `confirmation` (exact source name). Single-use move of unchanged DLQ items. |
| `POST /preview-removal` | `entity`, `subqueue`, `sequenceNumbers`. Returns `eligible`, `skipped`, `stale`, `expiresAt`. |
| `POST /remove` | `reviewId`, `entity`, `subqueue`, `confirmation` (exact entity name). Single-use removal of unchanged items. |
| `POST /snapshots` | `name` (`1–64` ASCII letters, digits, hyphens, or underscores). Saves broker state in memory (`201`, overwrites existing name; max 32 snapshots). |
| `POST /snapshots/restore` | `name`, `confirmation` (exact snapshot name). Replaces live state and invalidates active links/handles/versions (`204`). |
| `DELETE /snapshots` | `name`. Deletes a saved snapshot (`204`). |

Dropping the cookie or rotating antiforgery proof forfeits owned lock handles (locks expire normally).

### Fault injection (opt-in)

Requires `SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true` on the broker (otherwise `404`/`405`).

| Route | Body and effect |
| --- | --- |
| `GET /faults` | Returns `enabled`, `seed`, and `rules` (including `triggeredCount`). |
| `POST /faults` | `SaveFaultRule`: optional `id`, `entityPath` (`*`/omitted for all), `operation` (`Any`\|`Send`\|`Receive`\|`Settle`\|`RenewLock`\|`Management`), `type` (`ServerBusy`\|`MessageLockLost`\|`SessionLockLost`\|`Latency`\|`DetachLink`\|`CloseConnection`), optional `probability` (`0`–`1`), `maxTriggers`, `delayMilliseconds` (`1`–`30000` for `Latency`, `0` otherwise), `activeFromUtc`, `activeUntilUtc`. Returns `201`. |
| `DELETE /faults/{id}` | Removes one rule; returns the updated rule set or `404`. |
| `DELETE /faults` | `{ "confirm": true }` clears all rules; `false` returns `400`. |

### Manual broker clock (opt-in)

Requires `--manual-clock` or `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true` (in-memory only; see [Manual broker clock](manual-clock.md)).

| Route | Body and effect |
| --- | --- |
| `GET /clock` | Returns `{ "mode": "Manual", "utcNow": "..." }` and optional next deadlines. |
| `POST /clock/advance` | `{ "elapsed": "01:00:00" }` (strictly positive `TimeSpan`, up to `365` days). Advances broker UTC and processes due deadlines. |

### Entity and rule administration

Pass metadata `target` (`kind`, `name`, plus `topic` for subscriptions) and `version` from `/entity` or `/rules`. `Config.json`-owned entities reject edits unless `SERVICEBUSLITE_CONFIG_EDITABLE=true`.

| Route | Required fields |
| --- | --- |
| `POST /entities` | `target`, optional `settings` (subscriptions also require topic `parentVersion`). |
| `PUT /entity` | `target`, `version`, changed `settings` only (`defaultTimeToLive`, case-sensitive [status](compatibility.md#entity-suspension), plus `lockDuration`, `maxDeliveryCount`, `deadLetterOnExpiration` for queues/subscriptions). |
| `DELETE /entity` | `target`, `version`, `confirmation` (exact stored name); returns `204`. |
| `POST /rules`, `PUT /rule` | Subscription `target`, `version`, `rule` (`name` plus `sqlFilter` + optional `sqlAction`, or `correlation` + typed `applicationProperties`). |
| `DELETE /rule` | Subscription `target`, `version`, `name`, `confirmation` (exact rule name). |

## Limits

| Area | Limit |
| --- | --- |
| HTTP request body / encoded AMQP message | 256 KiB each |
| Page size (`limit`) / sequences | 1–100 (default `100`); positive decimal strings up to `9223372036854775807` |
| `/search` per call | 1,000 rows scanned, 100 details inspected, or 50 matches returned |
| `/preview-routing` / `/preview-redrive` rules | 500 / 100 rules (empty subscriptions count as 1) |
| `/receive` / batch sequences | `maxMessages` 1–100, `waitSeconds` 0–30; 1–100 distinct sequences on `/receive-deferred` and `/preview-*` |
| Fault rules | Entity path ≤ 512 chars; rule ID ≤ 64 chars; probability `0–1`; `delayMilliseconds` `1–30000` |
| Review TTL / interactions / lock handles | 2 min single-use review; up to 64 interactions (10 min idle), 1,000 handles each |
| Snapshots | `1–64` ASCII chars; up to 32 retained snapshots per broker |

## Errors

Responses set `Cache-Control: no-store`. Check HTTP status first (host/origin rejections may have an empty body). A write can take effect even if the local client or broker times out before acknowledgement. Inspect the destination before retrying. Never auto-retry writes after a disconnect or `Uncertain`.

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
