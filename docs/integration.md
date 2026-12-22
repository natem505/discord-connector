# EyeDuct v1 Redis integration

The connector implements the [finalized handoff](connector.md#redis-streams-v1-handoff). The broker assigns an ID to each entry and stores one field, `payload`, containing up to 256 KiB of UTF-8 JSON. The connector validates before enqueue and publication. Core owns group `eyeduct:ingestion:v1`, the receiving journal and acknowledgments.

| Traffic | Stream | JSON delivery |
| --- | --- | --- |
| Fresh observations from the authorized gateway | `eyeduct:messages:v1` | `live` |
| History scans, gateway catch-up and observations during an append outage | `eyeduct:messages:v1:playback` | `historical` |
| Synthetic events and deliberate playback | `eyeduct:messages:v1:playback` | `replay` or unchanged archived bytes |
| Queued live observations recovered after interruption, disconnect or unconfirmed append | `eyeduct:messages:v1:playback` | Unchanged archived bytes |

Both keys are fixed. An unconfirmed live append might already exist in Redis. The connector retries through playback with the same application ID, observation time and bytes. The Redis IDs may differ. The consumer deduplicates using its shared durable journal.

## Run the producer checks

Use Redis 7.2+ and put `redis-server` on PATH. Run from the connector checkout.

```sh
source .venv/bin/activate
python -m pytest -q
ruff check .
ruff format --check .
```

The Redis test uses a private Unix socket and a producer ACL permitting only `XADD` on playback. It verifies zero live entries and denied reads, trims and appends to the live or unrelated keys. It also checks original fixture bytes, synthetic events, REST history and gateway catch-up. A skipped Redis test means the server executable was unavailable, and a socket bind failure requires a shell with local socket access.

## Joint offline test with Core

Use a fresh temporary directory and a clean Core journal for each run. The commands below assume the connector checkout and a Core CLI installed in its own environment. Use the absolute socket URL printed by the first block in both environments.

### 1. Start isolated Redis and publish the fixture

Run in the connector checkout with its virtual environment active. This creates an ephemeral playback-only ACL user. The password stays out of process arguments and output.

```sh
source .venv/bin/activate
eyeduct_test_dir=$(mktemp -d /tmp/eyeduct-e2e.XXXXXX)
redis-server --port 0 --unixsocket "$eyeduct_test_dir/redis.sock" \
  --unixsocketperm 700 --save "" --appendonly no --daemonize yes \
  --pidfile "$eyeduct_test_dir/redis.pid" --logfile "$eyeduct_test_dir/redis.log"
export EYEDUCT_TEST_DIR="$eyeduct_test_dir"
export EYEDUCT_REDIS_URL="unix://$eyeduct_test_dir/redis.sock"
printf '%s\n' "$EYEDUCT_REDIS_URL"
python - <<'PY'
import os
from pathlib import Path
from secrets import token_hex

from redis import Redis

directory = Path(os.environ["EYEDUCT_TEST_DIR"])
password = token_hex(24)
with Redis.from_url(os.environ["EYEDUCT_REDIS_URL"]) as redis:
    redis.acl_setuser(
        "playback-writer",
        enabled=True,
        passwords=["+" + password],
        keys=["eyeduct:messages:v1:playback"],
        commands=["+xadd"],
    )
with open(directory / "producer.secret", "x", opener=lambda path, flags: os.open(path, flags, 0o600)) as secret:
    secret.write(password)
PY
EYEDUCT_REDIS_URL="unix://playback-writer:$(cat "$eyeduct_test_dir/producer.secret")@$eyeduct_test_dir/redis.sock" \
  EYEDUCT_OUTBOX="$eyeduct_test_dir/connector/queue.sqlite" \
  python -m eyeduct_discord_connector --redis --playback fixtures/messages.jsonl
```

Expect `Published 10 playback events, pending 0`. The default local Redis user is for this disposable, private socket only. In deployment, give Core and operators separate ACL users.

### 2. Drain with Core

Run in Core's own CLI environment. Set the URL to the same socket printed above and create a fresh journal directory.

```sh
export EYEDUCT_REDIS_URL='unix:///tmp/eyeduct-e2e.REPLACE/redis.sock'
eyeduct_core_test_dir=$(mktemp -d /tmp/eyeduct-core.XXXXXX)
eyeduct redis --database "$eyeduct_core_test_dir/connected.sqlite3" --consumer playback-1
```

Playback is the default lane. Drain exits when empty. If needed, `eyeduct redis --help` shows CLI options. Leave `--follow` unset. Keep one active worker for this stream.

### 3. Verify and stop

Run in the connector shell with the uncredentialed disposable socket URL and the temporary path from step 1.

```sh
redis-cli -s "$eyeduct_test_dir/redis.sock" XLEN eyeduct:messages:v1
redis-cli -s "$eyeduct_test_dir/redis.sock" XLEN eyeduct:messages:v1:playback
redis-cli -s "$eyeduct_test_dir/redis.sock" XPENDING eyeduct:messages:v1:playback eyeduct:ingestion:v1
redis-cli -s "$eyeduct_test_dir/redis.sock" SHUTDOWN NOSAVE
```

| Check | Expected after one successful drain |
| --- | --- |
| Live length | 0 |
| Playback length | 10, including the acknowledged entries |
| Core receipts | 10 total. Eight recorded, one duplicate and one late. |
| Stored revisions | Nine unique revisions across six messages. Six creates, two edits and one deletion. |
| Line 2 | Same application ID and bytes as line 1, distinct Redis entry ID. Acknowledged as a duplicate of the create. |
| Line 5 | Older edit received after the newer edit on line 4. Stored as late without replacing the newer state. |
| Effective delivery | Replay for all receipts. Original JSON delivery labels remain unchanged. |
| Pending | 0 in Redis for the playback group and 0 in the connector outbox. |

This is the acceptance procedure for the joint test. The connector's isolated tests exercise the producer and Redis. Run Core's drain and confirm receipts before recording a cross-repository pass.

## Before authorized collection

- Use a dedicated Redis 7.2+ instance or database per environment. Use TLS with certificate and hostname verification for remote connections. Grant each writer `XADD` on its authorized keys. A playback-only identity must be denied the live key. Give Core its own group and read permissions and separate restricted operator access.
- Enable Redis persistence, prevent expiry and use a no-eviction policy for both keys. Monitor capacity, group lag and oldest pending age. Pause publication before capacity is exhausted. The connector never trims, deletes or manages groups. Only an approved retention process may archive and trim after confirming it protects unread and pending entries.
- Confirm approved guilds, channels and history start IDs. Verify View Channel, Read Message History and Message Content access. Approve local outbox storage, encryption, backlog limits and restricted review. Confirm equal-time edit handling and how to reconcile unavailable edits or deletions.
- Set `DISCORD_BOT_TOKEN` in the connector identity's private `~/.config/eyeduct-discord-connector/runtime.env` file. The launcher reads it into its own environment and includes it in the producer's protected values. Core and Redis need no access to the file. Use `python -m eyeduct_discord_connector.launcher --check` for Discord HTTPS authentication only. Once collection is authorized and the channel, outbox and Redis settings are exported, run `python -m eyeduct_discord_connector.launcher`. Ctrl+C or SIGTERM closes the client and allows a final flush. Interrupted rows remain in the outbox.
- On producer append failure check Redis reachability, capacity and ACLs. Leave the outbox intact and correct the cause before restarting. If Core stops with a pending entry, follow the [restricted review procedure](connector.md#failures-and-restricted-review). A new entry behind the pending one cannot unblock the group.
