# EyeDuct Discord Connector

An independent Python service that captures authorized Discord messages and publishes validated EyeDuct v1 events. It makes no trading decisions. The default entry point runs offline. A separate launcher handles authorized bot authentication.

## Run the demo

Use Python 3.11+ in an isolated environment.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python -m eyeduct_discord_connector
python -m pytest -q
ruff check .
ruff format --check .
```

The demo sends a synthetic create, edit and tombstone through validation and an in-memory outbox to a memory publisher. Expect `Published 3 synthetic playback events, pending 0`. No credentials, network or Discord installation are needed to run the demo after package installation.

The tests block Discord login and HTTP calls. They exercise the callback path and Redis Streams with simulated messages. When `redis-server` is on PATH, `tests/test_redis_local.py` also starts a disposable server on a private Unix socket, writes to the playback stream using a restricted producer, verifies the live stream stays empty and stops the server. This test needs local socket permission. It ignores external connection settings.

For a manual Redis demo, point `EYEDUCT_REDIS_URL` at a **disposable** Redis instance and set `EYEDUCT_OUTBOX` to a path in a private directory. Run `python -m eyeduct_discord_connector --redis`. This writes only to playback. It uses a separate database with `.demo.sqlite` appended to the configured path. Run it again after a failure to drain pending entries. Use `--redis --playback fixtures/messages.jsonl` to send the supplied archive, preserving original bytes and using a dedicated `.playback.sqlite` queue. Never point the demo at an operational stream.

## Configuration

Export variables through the host. The program does not load dotenv files. [.env.example](.env.example) contains placeholders.

| Variable | Meaning |
| --- | --- |
| `EYEDUCT_CHANNELS` | JSON array of authorized scopes. Empty by default. Requires positive integer guild, channel and exclusive initial history IDs. |
| `EYEDUCT_LIVE_STREAM` | Fixed live key `eyeduct:messages:v1` |
| `EYEDUCT_PLAYBACK_STREAM` | Fixed key for history and replay, `eyeduct:messages:v1:playback`. |
| `EYEDUCT_REDIS_URL` | Secret injected by the operator. TLS (`rediss://`) or a private Unix socket (`unix://`), without URL query options. |
| `EYEDUCT_OUTBOX` | SQLite file in a connector-only directory, e.g. `state/pending.sqlite`. Required by the configured runtime. |
| `DISCORD_BOT_TOKEN` | Set only in the private `~/.config/eyeduct-discord-connector/runtime.env` file. The launcher loads it into its own process environment. |

Example scope with synthetic IDs. Omit `author_ids` to allow all authors within that channel. Each additional channel or thread needs an explicit entry. Use a JSON producer that preserves integer precision.

```json
[{"guild_id":101,"channel_id":202,"after_id":300,"alias":"demo","author_ids":[404,405]}]
```

## Local bot credentials

Open the private file with `nano ~/.config/eyeduct-discord-connector/runtime.env`. Enter the raw authorized bot token after `DISCORD_BOT_TOKEN=`, without quotes or a prefix. The directory must be owned by the launcher user with mode `700` and the file with mode `600`. The launcher reads the assignment as data. Keep bot credentials out of repository files and command-line arguments.

From the connector virtual environment, run `python -m eyeduct_discord_connector.launcher --check` after adding the authorized token. This checks Discord HTTPS authentication without opening the gateway or contacting Redis. It does not verify channel access, privileges or Redis connectivity.

## Project notes

- [Supplied contract](docs/connector.md), [schema](contracts/message-v1.schema.json) and [fixtures](fixtures/messages.jsonl) are unchanged. Core-specific links and code in the supplied document belong to the consumer.
- [Architecture and recovery](docs/architecture.md) describes fields, delivery, security and failure handling.
- [Source review](docs/source-review.md) records reuse decisions and license findings.
- [Milestone and integration checklist](docs/integration.md) records verification and outstanding decisions.
