# Working on the Discord connector

- Read `contracts/message-v1.schema.json`, `docs/connector.md` and `fixtures/messages.jsonl` first. Treat them as supplied inputs. Coordinate proposed contract changes in writing before touching them. Never access the Core repository.
- Collect authorized guild/channel pairs only. Author IDs can narrow scope. Use a supported bot, never a user token. Keep development and tests offline. No live login, real credentials, external publication or source expansion without explicit authorization.
- Keep this service independent of interpretation, analyst formatting, trading, brokerages, market data and LLMs. No Core imports, credentials, runtime files or database access.
- Treat `examples/` as read-only reference material. Never track, package, run or import it. Check licenses before reusing code.
- Select fields explicitly, retain unmodified text and ordered metadata, require complete snapshots and UTC source times, and keep tombstones minimal. Never execute content, fetch URLs or attachments, or log bodies, secrets or raw exceptions.
- Validate before enqueue and publication. Preserve exact bytes and application IDs on retry. Route by trusted origin, isolate playback, and advance recovery checkpoints only with durable capture. Coordinate production access, stream settings, retention and quarantine before deployment.
- Run `python -m pytest`, `ruff check .` and `ruff format --check .` in the project environment. Update architecture, integration decisions and verification notes when behavior changes.
