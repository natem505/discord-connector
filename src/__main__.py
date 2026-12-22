"""Offline by default. No Discord login path."""

import argparse
import asyncio
import logging
from contextlib import closing
from pathlib import Path

from .collector.simulated import simulate
from .config import Settings
from .publishing.outbox import Outbox
from .publishing.streams import MemoryPublisher, RedisPublisher
from .service import Connector


async def demo(redis: bool, playback: Path | None = None):
    settings = Settings.from_env()
    path = None
    if redis:
        if not settings.redis_url or not settings.outbox:
            raise ValueError("missing Redis URL or outbox path")
        suffix = ".playback.sqlite" if playback else ".demo.sqlite"
        path = settings.outbox.with_name(settings.outbox.name + suffix)
        publisher = RedisPublisher.connect(settings.redis_url)
    else:
        publisher = MemoryPublisher()
    try:
        # Never drain an operational outbox in a simulation.
        with closing(Outbox(path)) as box:
            connector = Connector(
                box,
                publisher,
                settings.streams,
                playback_only=True,
                secrets=settings.protected_values(),
            )
            if box.pending:
                print("Resuming pending entries only. No new input loaded.")
            elif playback:
                connector.playback_file(playback)
            else:
                simulate(connector)
            await connector.flush()
            label = "playback" if playback else "synthetic playback"
            print(f"Published {connector.health.published} {label} events, pending {box.pending}")
    finally:
        if redis:
            await publisher.aclose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--redis",
        action="store_true",
        help="append to a disposable Redis playback stream",
    )
    parser.add_argument(
        "--playback", type=Path, metavar="JSONL", help="validate and replay an archive"
    )
    args = parser.parse_args()
    logging.getLogger("redis").disabled = True
    try:
        asyncio.run(demo(args.redis, args.playback))
    except Exception:  # noqa: BLE001 - prevent tracebacks with connection details
        raise SystemExit(
            "Playback failed. Check input, configuration, outbox and transport availability."
        ) from None
