"""Project Discord-shaped snapshots onto the closed contract without traversing clients."""

import re
from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

from .contract import InvalidEvent, encode

Delivery = Literal["live", "historical", "replay"]


def _id(value):
    if isinstance(value, str) or (type(value) is int and value > 0):
        return str(value)
    raise InvalidEvent("missing source ID")


def _utc(value: datetime) -> str:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise InvalidEvent("missing timezone or timestamp")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _present(**fields):
    return {k: v for k, v in fields.items() if v is not None}


def _envelope(guild_id, channel_id, message_id, delivery, observed, alias, name):
    return {
        "schema_version": "1.0",
        "source": "discord",
        "event_id": str(uuid4()),
        "workspace_id": _id(guild_id),
        "channel": _present(id=_id(channel_id), alias=alias, name=name),
        "message_id": _id(message_id),
        "ingested_at": _utc(observed),
        "delivery": delivery,
    }


def _embed(embed):
    author = embed.author
    label = None
    if getattr(author, "name", None) is not None:
        author_id = getattr(author, "id", None)
        label = _present(
            name=author.name,
            id=_id(author_id) if author_id is not None else None,
            discriminator=getattr(author, "discriminator", None),
            is_bot=getattr(author, "bot", None),
        )
    return _present(
        type=embed.type,
        title=embed.title,
        description=embed.description,
        author=label,
        footer=getattr(embed.footer, "text", None),
        color=embed.color.value if embed.color is not None else None,
        timestamp=_utc(embed.timestamp) if embed.timestamp is not None else None,
        fields=[_present(name=f.name, value=f.value, inline=f.inline) for f in embed.fields],
    )


def _attachment(item):
    return _present(
        id=_id(item.id),
        filename=item.filename,
        size_bytes=item.size,
        content_type=item.content_type,
        width=item.width,
        height=item.height,
        description=item.description,
        is_spoiler=item.is_spoiler(),
    )


def _reference(message):
    ref = message.reference
    if ref is None:
        return None
    if ref.type.name == "forward":
        kind = "forward"
    elif message.type.name == "reply":
        kind = "reply"
    else:
        kind = "reference"
    return _present(
        kind=kind,
        message_id=_id(ref.message_id),
        workspace_id=_id(ref.guild_id) if ref.guild_id is not None else None,
        channel_id=_id(ref.channel_id) if ref.channel_id is not None else None,
    )


def _mentions(message):
    # Discord combines @everyone and @here in a single notification flag.
    tokens = (
        set(re.findall(r"@(everyone|here)\b", message.content))
        if message.mention_everyone
        else set()
    )
    return {
        "user_ids": [_id(user.id) for user in message.mentions],
        "role_ids": [_id(role) for role in message.raw_role_mentions],
        "channel_ids": [_id(channel) for channel in message.raw_channel_mentions],
        "everyone": "everyone" in tokens,
        "here": "here" in tokens,
    }


def snapshot(message, delivery: Delivery, *, observed: datetime, alias: str | None = None) -> bytes:
    """Accept only a complete create or a fetched/history snapshot, never an update patch."""
    try:
        author = message.author
        event = _envelope(
            message.guild.id,
            message.channel.id,
            message.id,
            delivery,
            observed,
            alias,
            getattr(message.channel, "name", None),
        )
        event.update(
            event_type="message.created",
            created_at=_utc(message.created_at),
            author=_present(
                id=_id(author.id),
                username=author.name,
                display_name=getattr(author, "display_name", None),
                discriminator=getattr(author, "discriminator", None),
                is_bot=author.bot,
                is_webhook=message.webhook_id is not None,
            ),
            content=message.content,
            embeds=[_embed(item) for item in message.embeds],
            attachments=[_attachment(item) for item in message.attachments],
            mentions=_mentions(message),
            reference=_reference(message),
        )
        if message.edited_at is not None:
            event.update(event_type="message.edited", edited_at=_utc(message.edited_at))
        return encode(event)
    except (AttributeError, TypeError, OverflowError):
        raise InvalidEvent("incomplete snapshot") from None


def tombstone(
    guild_id,
    channel_id,
    message_id,
    delivery: Delivery,
    *,
    observed: datetime,
    deleted_at: datetime | None = None,
    alias: str | None = None,
    channel_name: str | None = None,
) -> bytes:
    event = _envelope(guild_id, channel_id, message_id, delivery, observed, alias, channel_name)
    event["event_type"] = "message.deleted"
    if deleted_at is not None:
        event["deleted_at"] = _utc(deleted_at)
    return encode(event)
