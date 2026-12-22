# Local management API v1

Use `http://127.0.0.1:5300/$explorer/api/v1` on the administration listener. The API shares Explorer's [browser safety checks](browser-safety.md). These checks do **not** authenticate local clients. Use synthetic data on a trusted development machine.

Explorer defaults on for loopback and off for wildcard binds. Set `SERVICEBUSLITE_UI_ENABLED=false` to disable the entire branch, or `true` to opt in on a wildcard bind. Publish ports on loopback only. Admin-only hosts without a management reader return 404 for this branch. `/health` and SDK Atom routes remain separate.

## Peek from a script

These Bash examples use `curl` and `jq`. Start with an `orders` queue containing a message. Use its current instance ID and an actual sequence from the page:

```bash
api='http://127.0.0.1:5300/$explorer/api/v1'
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

## GET contract

Send no request body. URL-encode individual query values and supply each field once. Field names and enum names are case-insensitive. Use the returned entity names and hyphenated GUIDs. A **target** is `kind`, `name`, `instanceId` and, only for a `Subscription`, its parent `topic` name. The instance ID belongs to the selected entity.

| Path | Query | Result |
|---|---|---|
| `/namespace` | None | `ready`, `version`, `storageMode`, `startedAt`. Check `ready` even on HTTP 200. |
| `/entities` | `kind=Queue`, `Topic` or `Subscription`; optional `search`, `continuation`, `limit` | `items` with `id`, settings, ownership and allowed actions, plus `continuation`. For subscriptions only, supply `topic` and `topicInstanceId` from a topic list, e.g. `?kind=Subscription&topic=events&topicInstanceId=<guid>`. |
| `/entity` | `kind`, `name` and, for a subscription, `topic` | Metadata `target`, `settings`, `configurationOwned`, `version` and any subscription rules. |
| `/rules` | `topic`, `subscription` | Editable target, current version, rules, implicit default and SQL limits. |
| `/counts` | Target | `active`, `locked`, `deferred`, `scheduled`, `deadLetter`, `observedAt`. Topic counts describe pending publishes. |
| `/messages` | Target, `subqueue=Main` or `DeadLetter`; optional `state`, `fromSequence`, `limit` | Summary `items` and `nextSequence`. States: `Active`, `Locked`, `Deferred`, `Scheduled`. Topics support only `Main` and pending schedules. |
| `/message` | Target, `subqueue`, positive `sequenceNumber` | Exact detail including `summary`, base64 `body`, body kind, section lengths and typed properties. |
| `/body` | Same as `/message` | Exact bytes as `application/octet-stream`, attachment `message.bin`. The producer cannot choose the filename or media type. |
| `/antiforgery` | None | `{ "requestToken": "…" }` and a paired ASP.NET Core cookie for commands. |

Lists default to `limit=100`; valid limits are 1–100. Pass the opaque entity continuation back with the same kind, parent and search. `fromSequence` is inclusive and defaults to 0. Pass `nextSequence` unchanged for the next message page. A null continuation or next sequence ends the list. Restart after changing filters. Pages are live snapshots; browsing does not acquire a lock, increment delivery counts or reveal settlement tokens.

JSON uses camelCase fields and named enums. Sequences are decimal **strings** through `9223372036854775807`; keep them as strings in JavaScript. Timestamps include a UTC offset. A property has `type` and invariant text `value` (base64 for binary); an explicit null has type `null` and a null value. Missing keys stay absent. Both detail routes cap raw bodies at 256 KiB before JSON encoding. Treat all returned content as untrusted data.

## Send and inspect a synthetic message

This Python 3 example sends one message to `orders` and inspects it by sequence. Run it on a private broker without competing receivers. Keep the same cookie and request token throughout an interaction.

```python
import base64, http.cookiejar, json, urllib.request

origin = "http://127.0.0.1:5300"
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

Continue in the same Python session after creating the two `WorkerOffline` dead letters in the [Explorer walkthrough](management-ui.md#recover-several-dead-letters). Choose exact sequences from the printed list. The preview sends nothing. Check each destination and copy count before typing the queue name.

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

Each move has its own transaction. `Committed` includes a new sequence for a queue; a topic can create multiple deliveries. `Skipped` covers exclusions and changes after preview, `Failed` a rejected move, and `Cancelled` an unattempted move. `Unknown` stops the batch. A lost response can hide committed moves. Inspect the DLQ, destinations and consumer logs before selecting any remaining items for a new review.

## Commands

Command routes are registered separately under the same version prefix when their services are available. Obtain `/antiforgery` first. Retain its cookie, send the token in `RequestVerificationToken`, and set `Origin` to the exact scheme, host and port of the listener. Send `Content-Type: application/json` with optional UTF-8 charset. The 256 KiB request limit includes JSON and base64 overhead; the encoded AMQP message has its own 256 KiB limit. Keep bodies, credentials and proof out of URLs and logs.

Use the full `id` from `/entities` as `entity` or `destination`. Use the full `key` from `/messages` as `key` or `source`. Send `subqueue` explicitly for DLQ actions. A **draft** contains `destination` (queue or topic), base64 `body` and optional `messageId`, `subject`, `correlationId`, `replyTo`, `contentType`, `timeToLive` (e.g. `"00:05:00"`), `scheduledFor` (UTC) and `applicationProperties` (e.g. `{"region":{"type":"string","value":"west"}}`).

| POST path | JSON body and effect |
|---|---|
| `/search` | `query` with `entity` and optional `subqueue`, `sequence`, `messageId`, `subject`, `correlationId`, `contentType`, `enqueuedFrom`, `enqueuedBefore`, `deliveryCount`, `deadLetterReason`, `propertyName` with typed `property`, or literal `bodyContains`. Pass `nextSequence` as top-level `fromSequence` to continue. Scans up to 1,000 rows, 100 details or 50 matches. |
| `/preview-routing` | Topic draft. Predicts current copies, matched rules and property changes without sending. Up to 500 rules, counting an empty subscription as one. Scheduled publishes use the rules at activation. |
| `/send` | Draft. Returns `messageId` and, for queues and schedules, `sequenceNumber`. Immediate topic publishing may route to zero subscriptions. |
| `/cancel-scheduled` | `key`, `confirm: true`. Cancels a pending main-store schedule (204). |
| `/receive` | `entity`, optional `subqueue`, `maxMessages` (1–100), `waitSeconds` (0–30 for the first delivery). Defaults to one immediate `PeekLock` delivery. Check `timedOut`, `error` and individual `items`. |
| `/receive-deferred` | `entity`, `subqueue`, `sequenceNumbers` (1–100 distinct decimal strings). Acquires all requested deferred messages together or none. Both receive routes require `confirmDelete: true` for `mode: "ReceiveAndDelete"`, which permanently removes deliveries on receipt. |
| `/settle` | `entity`, `subqueue`, `handles` from this interaction, `action`: `Complete`, `Abandon`, `Renew`, `Defer` or `DeadLetter` (supply `reason` and optionally `description`). Check each `outcome` and `lockedUntil`. |
| `/redrive` | `source`, immediate `replacement` draft and `confirmation` equal to the exact source entity name. Atomically removes one available source and delivers its replacement. A topic with zero matches rejects the move. To retain the original, use `/send` instead. |
| `/preview-redrive` | `entity`, `subqueue: "DeadLetter"`, `sequenceNumbers` (1–100 unique positive decimal strings). Returns `reviewId`, `expiresAt`, `destination` and `items` with copy counts by path or an exclusion. Supports up to 100 routing rules, counting an empty subscription as one. A new recovery or deletion review replaces the previous one for this interaction. |
| `/redrive-batch` | `reviewId`, same `entity` and `subqueue`, `confirmation` equal to the exact source name. Single-use, two-minute recovery review. Moves unchanged messages back to their queue or parent topic. No matching subscriptions means no move. Returns one result per sequence. |
| `/preview-removal` | `entity`, `subqueue`, `sequenceNumbers` (1–100 distinct positive decimal strings). Review `eligible`, `skipped`, `stale` and `expiresAt`. A new preview replaces the previous review for this interaction. |
| `/remove` | `reviewId`, same `entity` and `subqueue`, `confirmation` equal to the exact entity name. The two-minute review can commit once. Inspect `removed`, `skipped` and `stale`. Only unchanged, available messages qualify. Each reviewed batch commits independently. |

The server tracks up to 64 automation interactions for receiving, deletion and recovery, with a ten-minute idle limit. Each interaction can own up to 1,000 lock handles. Renew before the returned deadline. Losing the cookie or changing the proof loses access to those handles; outstanding locks expire on the broker. Never infer ownership from a peeked sequence.

### Entity and rule administration

For definitions use a metadata `target` (`kind`, `name`, plus `topic` for a subscription). Use the opaque `version` supplied by `/entity` or `/rules`. Refresh after a change, recreation or restart. Configuration-owned topics, subscriptions and rules reject changes. A deleted queue still declared in startup configuration can return empty.

| Route | Required fields |
|---|---|
| `POST /entities` | `target`, optional `settings`. Creating a subscription also requires the topic's `parentVersion`. |
| `PUT /entity` | `target`, `version`, `settings` with changed fields only: `defaultTimeToLive`, case-sensitive [status](compatibility.md#entity-suspension) (`status`), and for queues or subscriptions `lockDuration`, `maxDeliveryCount`, `deadLetterOnExpiration`. |
| `DELETE /entity` | `target`, `version`, `confirmation` equal to the stored name (204). Removes messages and child definitions. |
| `POST /rules`, `PUT /rule` | Subscription `target`, `version`, `rule` with `name` and either `sqlFilter` with optional `sqlAction`, or `correlation` with system fields and typed `applicationProperties`. |
| `DELETE /rule` | Subscription `target`, `version`, `name`, `confirmation` equal to the exact rule name. Removing the last explicit rule can leave no matches. |

## Errors

Explorer responses, including errors, use `Cache-Control: no-store`. Check HTTP status before decoding. Read failures use `{ "code": "NotFound" }` or another code below; no storage or exception details are returned. Routing, host, origin or transport rejections can have an empty body.

| HTTP | Code | Action |
|---|---|---|
| 400 | `InvalidRequest` | Correct the target, filter, page size or sequence. |
| 403 | `Forbidden` | Check origin and the paired cookie and proof. |
| 404 | `NotFound` | Clear the selection. An exact read never substitutes a later message. |
| 409 | `StaleTarget` | Refresh entities after a deletion, recreation or restart. |
| 413 | `RequestTooLarge`, `PayloadTooLarge` | Remove the GET body, reduce a command, or skip an oversized detail. |
| 415 | `UnsupportedMediaType` | Send JSON encoded in UTF-8. |
| 503 | `Busy`, `Unavailable` | Back off before retrying a read; check readiness. |
| 503 | `Uncertain` | Inspect broker state before deciding whether to repeat a command. |

Cancelling the HTTP request signals cancellation to the reader. Discard incomplete responses and late results from a previous selection. A disconnected request does not imply an empty page or a rolled-back command. Never automatically repeat a send or destructive operation after an uncertain result.
