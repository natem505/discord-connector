"""Configuration supplied by the operator, never by message data."""

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlsplit

LIVE_STREAM = "eyeduct:messages:v1"
PLAYBACK_STREAM = "eyeduct:messages:v1:playback"


def positive_id(value: object) -> int:
    if type(value) is not int or not 0 < value < 2**64:
        raise ValueError("expected a positive integer Discord ID")
    return value


@dataclass(frozen=True)
class Scope:
    guild_id: int
    channel_id: int
    after_id: int
    alias: str | None = None
    author_ids: frozenset[int] | None = None

    def __post_init__(self):
        for value in (self.guild_id, self.channel_id, self.after_id):
            positive_id(value)
        if self.alias is not None and (not isinstance(self.alias, str) or not self.alias.strip()):
            raise ValueError("invalid alias")
        if self.author_ids is not None:
            if not self.author_ids:
                raise ValueError("empty author filter")
            object.__setattr__(self, "author_ids", frozenset(map(positive_id, self.author_ids)))

    def allows(self, author_id: int) -> bool:
        return self.author_ids is None or author_id in self.author_ids


@dataclass(frozen=True)
class Streams:
    live: str = LIVE_STREAM
    playback: str = PLAYBACK_STREAM

    def __post_init__(self):
        if not self.live.strip() or not self.playback.strip():
            raise ValueError("nonempty stream names required")
        if (
            self.live == self.playback
            or self.live == PLAYBACK_STREAM
            or self.playback == LIVE_STREAM
        ):
            raise ValueError("live and playback streams must be isolated")


@dataclass(frozen=True)
class Settings:
    streams: Streams
    scopes: tuple[Scope, ...]
    outbox: Path | None
    redis_url: str | None = field(repr=False)

    def __post_init__(self):
        if self.streams != Streams():
            raise ValueError("Redis Streams v1 requires the fixed live and playback keys")

    def protected_values(self) -> tuple[str, ...]:
        if not self.redis_url:
            return ()
        return self.redis_url, unquote(urlsplit(self.redis_url).password or "")

    @classmethod
    def from_env(cls):
        try:
            channels = json.loads(os.getenv("EYEDUCT_CHANNELS", "[]"))
            if not isinstance(channels, list):
                raise TypeError
            scopes = tuple(Scope(**channel) for channel in channels)
            if len({s.channel_id for s in scopes}) != len(scopes):
                raise ValueError
        except (TypeError, ValueError):
            raise ValueError("invalid channel configuration") from None
        path = os.getenv("EYEDUCT_OUTBOX")
        return cls(
            Streams(
                os.getenv("EYEDUCT_LIVE_STREAM", Streams.live),
                os.getenv("EYEDUCT_PLAYBACK_STREAM", Streams.playback),
            ),
            scopes,
            Path(path) if path else None,
            os.getenv("EYEDUCT_REDIS_URL") or None,
        )
