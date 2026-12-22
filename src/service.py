"""Capture and delivery run independently on one asyncio event loop."""

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from .config import Scope, Streams
from .publishing.outbox import Outbox
from .publishing.streams import Publisher
from .serialization.contract import MAX_BYTES, InvalidEvent, validate
from .serialization.messages import Delivery, snapshot, tombstone

log = logging.getLogger(__name__)


class PublicationFailed(RuntimeError):
    pass


@dataclass
class Health:
    connected: bool = False
    published: int = 0
    failed_attempts: int = 0
    source_gaps: int = 0
    blocked: bool = False

    def gap(self):
        self.source_gaps += 1
        log.warning("source capture incomplete")


class Connector:
    def __init__(
        self,
        outbox: Outbox,
        publisher: Publisher,
        streams: Streams | None = None,
        *,
        secrets: tuple[str, ...] = (),
        playback_only: bool = False,
    ):
        self.outbox = outbox
        self.publisher = publisher
        self.streams = streams or Streams()
        self.health = Health()
        self._secrets = secrets
        self._playback_only = playback_only
        self._append_failed = False
        if not playback_only:
            self.replay_pending_live()
        self._ready = asyncio.Event()
        self._ready.set()  # Drain persisted work on startup, even without new receipts.
        self._lock = asyncio.Lock()

    def replay_pending_live(self):
        self.outbox.replay_pending_live(self.streams.live, self.streams.playback)

    def capture(
        self,
        message,
        scope: Scope,
        delivery: Delivery,
        *,
        observed: datetime | None = None,
        history_scan: bool = False,
    ):
        if history_scan and delivery != "historical":
            raise InvalidEvent("invalid history route")
        if (message.guild.id, message.channel.id) != (scope.guild_id, scope.channel_id):
            raise InvalidEvent("source mismatch")
        if not scope.allows(message.author.id):
            if history_scan:
                self.outbox.skip_filtered(scope, message.id)
            return
        if delivery == "live" and self._append_failed and not self._playback_only:
            delivery = "historical"
        payload = snapshot(
            message, delivery, observed=observed or datetime.now(UTC), alias=scope.alias
        )
        history = (scope, message.id) if history_scan else None
        self._queue(payload, live=delivery == "live", history=history)

    def delete(
        self,
        scope: Scope,
        message_id: int,
        delivery: Delivery,
        *,
        author_id: int | None = None,
        channel_name: str | None = None,
    ):
        if scope.author_ids is not None:
            if author_id is None:
                self.health.gap()
                return
            if not scope.allows(author_id):
                return
        if delivery == "live" and self._append_failed and not self._playback_only:
            delivery = "historical"
        payload = tombstone(
            scope.guild_id,
            scope.channel_id,
            message_id,
            delivery,
            observed=datetime.now(UTC),
            alias=scope.alias,
            channel_name=channel_name,
        )
        self._queue(payload, live=delivery == "live")

    def playback(self, original: bytes):
        """An archived original retains its envelope, even if it declares live delivery."""
        self._queue(original, live=False)

    def playback_file(self, path: Path):
        """Validate a JSONL archive without modifying original event bytes."""

        def records():
            with path.open("rb") as source:
                count = 0
                while line := source.readline(MAX_BYTES + 3):
                    payload = (
                        line.removesuffix(b"\n").removesuffix(b"\r")
                        if line.endswith(b"\n")
                        else line
                    )
                    validate(payload, self._secrets)
                    count += 1
                    yield payload
                if not count:
                    raise InvalidEvent("empty playback file")

        self.outbox.enqueue_playback(self.streams.playback, records())
        self._ready.set()

    def _queue(self, payload, *, live, history=None):
        event = validate(payload, self._secrets)
        if live and (self._playback_only or event["delivery"] != "live"):
            raise InvalidEvent("invalid route")
        stream = self.streams.live if live else self.streams.playback
        self.outbox.enqueue(stream, payload, live=live, history=history)
        self._ready.set()

    async def flush(self, *, attempts: int = 3, delay: float = 0.25):
        if attempts < 1 or delay < 0:
            raise ValueError("invalid retry settings")
        async with self._lock:
            self._ready.clear()
            while row := self.outbox.head():
                seq, stream, live, payload = row
                self.health.blocked = True
                event = validate(payload, self._secrets)
                expected = self.streams.live if live else self.streams.playback
                if stream != expected or (
                    live and (self._playback_only or event["delivery"] != "live")
                ):
                    raise InvalidEvent("outbox route mismatch")
                for attempt in range(attempts):
                    try:
                        await self.publisher.publish(stream, payload)
                    except asyncio.CancelledError:
                        if live:
                            self.replay_pending_live()
                        raise
                    except Exception:  # noqa: BLE001 - redact transport errors at the boundary
                        self.health.failed_attempts += 1
                        self._append_failed = True
                        if live:
                            self.replay_pending_live()
                            stream, live = self.streams.playback, False
                        log.warning("stream append unconfirmed, attempt %d", attempt + 1)
                        if attempt + 1 == attempts:
                            raise PublicationFailed("unconfirmed entry retained") from None
                        await asyncio.sleep(delay * 2**attempt)
                    else:
                        self.outbox.acknowledge(seq)
                        self.health.published += 1
                        self.health.blocked = False
                        break
            self._append_failed = False

    async def deliver(self):
        """Long-running worker. Supervise storage and validation errors as fatal."""
        while True:
            await self._ready.wait()
            try:
                await self.flush()
            except PublicationFailed:
                await asyncio.sleep(10)
                self._ready.set()
