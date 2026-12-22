# Inbound message contract 1.0

The independent `eyeduct-discord-connector` collects authorized messages and serializes them. EyeDuct consumes events only. Route all servers and analysts through the same contract. Leave attribution, formatting, classification, strategy and trade decisions to EyeDuct.

[JSON Schema, draft 2020-12](../contracts/message-v1.schema.json) · [Synthetic examples](../fixtures/messages.jsonl) · [Runtime validator](../src/eyeduct/ingestion/contract.py)

## Producer requirements

Send a UTF-8 JSON object of at most 256 KiB per event. No repeated keys, unknown fields, numeric IDs, implicit delivery modes or unsupported versions. JSONL files use one object per line, no blank lines. The first fixture is a plain alert, line 3 a webhook relay, lines 4–5 out-of-order edits, line 6 a reply and line 10 a deletion.

| Fields | Meaning |
| --- | --- |
| `schema_version`, `event_id`, `source`, `event_type` | Literal `"1.0"`, globally unique opaque event ID stable across retries, source slug such as `discord`, and one event type below. Mint a fresh ID for each new revision. |
| `workspace_id`, `channel`, `message_id` | Workspace or guild ID (explicit null for an unscoped source), channel object with required `id` and optional `name` and `alias`, and original message ID. Null workspace grants no permission to collect private messages. |
| `ingested_at`, `delivery` | Producer observation time and required source classification. Use `live` for original real-time delivery, `historical` for backfill or reconnect history, `replay` for deliberate playback. Preserve these fields when replaying an archived original locally. |
| `message.created` | Full snapshot with `author`, `created_at` and verbatim `content`, including the empty string for embed-only or attachment-only posts. |
| `message.edited` | Full replacement snapshot including original `created_at` and required `edited_at`. Never send a patch. If history provides only the edited snapshot, send the edit alone. |
| `message.deleted` | Tombstone with just the common envelope and optional `deleted_at` if known. Do not reconstruct a missing body or manufacture an edit time. |

Use case-sensitive stable ID strings up to 128 ASCII characters as specified in the schema. Send all timestamps in UTC, e.g. `2026-10-16T14:00:00.120Z` or `2026-10-16T14:00:00+00:00`. Preserve up to six fractional digits. Runtime validation also checks calendar validity and rejects edits before creation. Never substitute processing time for source time.

**Snapshot metadata**

- `author` requires `id`, `username`, `is_bot` and `is_webhook`. Preserve `display_name` and string `discriminator` when available, including leading zeros.
- Keep `embeds` and their `fields` in order, including repeated names. Preserve title, description, embedded author, field values and inline flags, footer, type, color and timestamp when available. Embedded authors are unverified labels.
- `attachments` contain ID, filename, byte size and available media type, dimensions, description and spoiler flag. Do not send file bytes, signed URLs or download instructions.
- `mentions` separates user, role and channel IDs from `everyone` and `here`. A `reference` identifies a reply, forward or other reference by target message ID and available workspace/channel IDs. No recursive message objects.

Never serialize credentials, headers, sessions, authenticated objects or arbitrary provider metadata. The closed schema rejects extra fields at every level. Free text stays untrusted and may contain sensitive information. The validator cannot detect every secret inside text. Withhold unsafe records at the producer and report only redacted diagnostics. Do not rewrite source text or dereference links.

## Consumption and recovery

```python
from pathlib import Path

from eyeduct.ingestion.journal import open_journal
from eyeduct.ingestion.source import FixtureSource

with open_journal(":memory:") as journal:
    for receipt in journal.consume(FixtureSource(Path("fixtures/messages.jsonl"))):
        assert receipt.is_replay
```

A `MessageSource` yields `Delivery(payload: bytes, playback=True)`. The playback flag belongs to the local adapter. Only the Redis live worker may disable it for a fresh delivery. Redis supplies an entry ID for diagnostics and a callback for acknowledgment. Neither belongs in JSON. The original `receipt.event.delivery` is preserved. Playback, duplicates and late arrivals have `effective_delivery="replay"` even when the payload says live. Historical and replay classifications cannot be promoted to live. A receipt describes capture only and cannot authorize orders.

| Receipt or error | Journal behavior |
| --- | --- |
| `recorded` | First occurrence of this revision with no later known revision. |
| `late` | Store a previously unseen older revision, including a create received after an edit. Never resurrect a deleted message. |
| `duplicate` | Same source revision and equivalent typed source data. Ignore changes to event ID, observation time and declared delivery for comparison. Preserve the original bytes and bind any new retry ID. |
| `IdentityConflict` | Reject a reused event ID pointing elsewhere, different data at the same revision, or an author ID or creation time change across snapshots. |
| `InvalidEvent` | Reject malformed data before persistence. The offline consumer stops at this record. Correct the source and retry from the start. |

Message identity is the tuple `(source, workspace_id, channel.id, message_id)`. Each message has one creation, zero or more edits ordered by UTC edit time and one possible terminal deletion. Arrival order is stored separately. If two different edits share the same timestamp, v1 fails closed. Confirm timestamp precision with the producer before connected use. A future revision identifier may be necessary.

## Redis Streams v1 handoff

Use a dedicated Redis 7.2+ instance or database per environment. Publish **one entry per event** with a server-assigned stream ID (`*`) and exactly one field named `payload`. Its value is the UTF-8 JSON bytes described above, without an outer envelope, compression or base64. Do not repeat field names. The 256 KiB limit applies before publishing. EyeDuct validates again after receipt.

| Producer intent | Redis stream | JSON `delivery` |
| --- | --- | --- |
| First observation on an authorized real-time feed | `eyeduct:messages:v1` | `live` |
| History, reconnect catch-up, uncertain freshness | `eyeduct:messages:v1:playback` | `historical` |
| Deliberate replay or synthetic traffic | `eyeduct:messages:v1:playback` | `replay` or unchanged original bytes |

A synthetic producer can publish a fixture through a binary Redis client in an isolated test environment.

```python
from pathlib import Path

payload = Path("fixtures/messages.jsonl").read_bytes().splitlines()[2]
client.xadd("eyeduct:messages:v1:playback", {b"payload": payload}, id="*")
```

- Publish each message's revisions in source order where possible. On uncertain publication, retry with the **same application IDs and source data**. A retry may receive a different Redis ID. Route reconnect history to playback. Never renew an old observation's timestamp to imply freshness.
- Give producers `XADD` access only to their authorized keys. Keep playback writers away from the live key. Only EyeDuct manages groups, pending entries and acknowledgments. Use separate access controls for readers and restricted operators. Protect remote connections with TLS. Keep credentials outside the stream, arguments and logs.
- Retain entries through acknowledgment and recovery. Do not trim or delete from the producer. Configure the deployment to prevent key expiry and eviction for these streams. The consumer never deletes entries. Enable Redis persistence and monitor capacity, group lag and oldest pending age. Pause publication before capacity is exhausted. Archive and trim only under a separately approved retention procedure that protects unread and pending IDs. Acknowledgment alone does not bound stream size.

### Consumer operation

[RedisStreamSource](../src/eyeduct/ingestion/redis_stream.py) implements `MessageSource`. Use **one active worker per stream**. Give each worker a unique 1–64 character name using letters, digits, dots, underscores or hyphens. Use the same durable SQLite journal for both streams in one environment and for all restarts. Keep synthetic test databases separate from operational ones. Parallel workers on the same stream and independent journals sharing the same group are unsupported.

1. EyeDuct creates group `eyeduct:ingestion:v1` separately on each stream using `XGROUP CREATE <stream> eyeduct:ingestion:v1 0-0 MKSTREAM`. An existing group is reused without resetting its cursor. The worker records the stream's last generated ID at startup with `XINFO STREAM`.
2. Check the oldest [pending entry](https://redis.io/docs/latest/commands/xpending/) before each new read. If none exists, [read one new entry](https://redis.io/docs/latest/commands/xreadgroup/) using `XREADGROUP GROUP eyeduct:ingestion:v1 <worker> COUNT 1 STREAMS <stream> >`. Drain mode exits when empty. `--follow` adds `BLOCK 1000` and keeps polling.
3. Validate, commit the event or deduplication result to file-backed SQLite with full synchronization, then issue [XACK](https://redis.io/docs/latest/commands/xack/) for that ID alone. Require a count of one before returning a receipt. No batch acknowledgment, `NOACK` or acknowledgment on iterator close. SQLite and Redis commit independently. Delivery is **at least once**.
4. After interruption, allow **60 seconds** of idle time before taking over the oldest pending ID, including one owned by the same worker. Follow mode waits. Drain mode exits nonzero if the ID is too young. Check the body still exists with `XRANGE`, then [claim it](https://redis.io/docs/latest/commands/xclaim/) using `XCLAIM` with the same idle threshold. Resume new reads only after pending work clears. The Python test harness can shorten this threshold.

**Effective delivery** is live only for a new, in-order, producer-declared live event read from the live stream above the startup ID. Startup backlog, claimed entries, playback traffic, late arrivals and duplicates are always replay. A historical or replay label on the live stream cannot be upgraded. The original label survives in the journal. An ID above the startup boundary does not prove timeliness or authorization. V1 relies on producer routing and access controls. It does not infer message age or establish trading eligibility.

### Failures and restricted review

| Condition | Behavior and recovery |
| --- | --- |
| SQLite write or commit fails | Stop without acknowledgment. Repair storage and restart using the same file. Earlier commits stand. |
| Connection lost, timeout, zero acknowledgment count or uncertain result | Stop. Check the group's pending list and restart. If Redis retained the entry after the SQLite commit, the duplicate is acknowledged after revalidation. |
| Wrong stream fields, invalid JSON/schema or identity conflict | Stop on the offending ID. No acknowledgment, automatic skip, payload logging or dead-letter copy. Later entries on that stream wait. |
| Missing pending body or failed claim | Stop and investigate retention or competing workers. Recover from a trusted archive before proceeding. |

There is no automatic retry loop after a processing failure. For invalid entries, suspend restart attempts and identify the stream, group and ID from restricted diagnostics. Preserve the original in place while investigating. Restart after a compatible validator or configuration fix if the original is valid. A permanently invalid record requires an authorized, durable quarantine decision outside this adapter. Publishing a correction behind it does not unblock the group. Never reset the group, delete the consumer or bulk-acknowledge to bypass review.
