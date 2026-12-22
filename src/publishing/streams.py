"""A publisher returns only when the transport acknowledges the append."""

from typing import Protocol

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from ..serialization.contract import MAX_BYTES, InvalidEvent


class Publisher(Protocol):
    async def publish(self, stream: str, payload: bytes) -> None: ...


class MemoryPublisher:
    def __init__(self):
        self.entries: list[tuple[str, bytes]] = []

    async def publish(self, stream: str, payload: bytes) -> None:
        self.entries.append((stream, payload))


class RedisPublisher:
    def __init__(self, client: Redis):
        self.client = client

    @classmethod
    def connect(cls, url: str):
        if not url.startswith(("rediss://", "unix://")) or "?" in url:
            raise ValueError("use a TLS or Unix socket Redis URL without query options")
        return cls(
            Redis.from_url(
                url,
                retry=Retry(NoBackoff(), 0),
                socket_timeout=5,
                socket_connect_timeout=5,
                decode_responses=False,
            )
        )

    async def publish(self, stream: str, payload: bytes) -> None:
        if not isinstance(payload, bytes) or len(payload) > MAX_BYTES:
            raise InvalidEvent("expected at most 256 KiB of bytes")
        if not await self.client.xadd(stream, {b"payload": payload}, id="*"):
            raise RuntimeError("missing stream acknowledgement")

    async def aclose(self):
        await self.client.aclose()
