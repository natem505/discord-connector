from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace as Object
from unittest.mock import AsyncMock, Mock

import pytest

from eyeduct_discord_connector.collector.bot import DiscordCollector
from eyeduct_discord_connector.collector.simulated import DEMO_SCOPE, example_message
from eyeduct_discord_connector.config import Settings
from eyeduct_discord_connector.serialization.contract import validate


@pytest.fixture
def bot(connector):
    connector.health.connected = True
    return DiscordCollector(connector, (DEMO_SCOPE,))


def channel_for(bot):
    channel = Object(
        guild=Object(id=101, me=object()),
        permissions_for=Mock(return_value=Object(view_channel=True, read_message_history=True)),
        fetch_message=AsyncMock(),
    )
    bot.get_channel = Mock(return_value=channel)
    return channel


def raw(**kwargs):
    return Object(guild_id=101, channel_id=202, message_id=303, **kwargs)


async def test_explicit_scope_and_intents(bot, connector):
    assert bot.intents.guild_messages and bot.intents.message_content and bot.intents.guilds
    assert not (bot.intents.dm_messages or bot.intents.members or bot.intents.presences)
    channel = channel_for(bot)
    msg = example_message()
    msg.channel.id = 999
    await bot.on_message(msg)
    msg.channel.id = 202
    msg.guild.id = 999
    await bot.on_message(msg)
    msg.guild = None
    await bot.on_message(msg)
    await bot.on_raw_message_edit(Object(guild_id=999, channel_id=202))
    await bot.on_raw_message_delete(Object(guild_id=None, channel_id=202))
    channel.fetch_message.assert_not_called()
    assert connector.outbox.pending == 0
    await bot.on_message(example_message())
    assert connector.outbox.pending == 1
    assert connector.outbox.cursor(DEMO_SCOPE) == DEMO_SCOPE.after_id


async def test_raw_edit_requires_full_revision(bot, connector):
    channel = channel_for(bot)
    msg = example_message("Full replacement")
    msg.edited_at = msg.created_at + timedelta(seconds=9)
    channel.fetch_message.return_value = msg
    patch = raw(data={"edited_timestamp": msg.edited_at.isoformat(), "content": "patch"})
    await bot.on_raw_message_edit(patch)
    channel.fetch_message.assert_awaited_once_with(303)
    await connector.flush()
    event = validate(connector.publisher.entries[0][1])
    assert event["event_type"] == "message.edited" and event["content"] == msg.content
    msg.edited_at += timedelta(seconds=1)
    await bot.on_raw_message_edit(patch)
    msg.edited_at = None
    await bot.on_raw_message_edit(raw(data={}))
    channel.fetch_message.side_effect = OSError("provider failure")
    await bot.on_raw_message_edit(patch)
    assert connector.outbox.pending == 0 and connector.health.source_gaps == 3


async def test_tombstones(bot, connector):
    await bot.on_raw_message_delete(raw(cached_message=None))
    await bot.on_raw_bulk_message_delete(raw(message_ids={401, 402}, cached_messages=[]))
    await connector.flush()
    events = [validate(payload) for _, payload in connector.publisher.entries]
    assert [event["message_id"] for event in events] == ["303", "401", "402"]
    assert all(e["event_type"] == "message.deleted" and "deleted_at" not in e for e in events)


async def test_author_narrows_scope(connector):
    scope = replace(DEMO_SCOPE, author_ids=frozenset([404]))
    bot = DiscordCollector(connector, (scope,))
    msg = example_message()
    msg.author.id = 123
    await bot.on_message(msg)
    await bot.on_raw_message_delete(raw(cached_message=msg))
    await bot.on_raw_message_delete(raw(cached_message=None))
    msg.author.id = 404
    msg.channel.id = 999
    await bot.on_message(msg)
    assert connector.health.source_gaps == 1 and connector.outbox.pending == 0
    await bot.on_message(example_message())
    await bot.on_raw_message_delete(raw(cached_message=example_message()))
    assert connector.outbox.pending == 2


async def test_history_resumes_after_last_committed_snapshot(bot, connector):
    channel = channel_for(bot)
    starts = []
    older = example_message()
    older.edited_at = older.created_at + timedelta(seconds=1)
    invalid = example_message()
    invalid.id = 304
    invalid.content = None
    newer = example_message()
    newer.id = 305

    async def history(*, after, oldest_first, limit):
        starts.append(after.id)
        assert oldest_first and limit is None
        for msg in (older, invalid, newer):
            if msg.id > after.id:
                yield msg

    channel.history = history
    await bot.on_message(newer)
    await bot.on_ready()
    assert connector.outbox.cursor(DEMO_SCOPE) == 303 and connector.health.source_gaps == 1
    await bot.on_disconnect()
    assert not connector.health.connected
    invalid.content = "available"
    await bot.on_resumed()
    assert connector.health.connected and starts == [300, 303]
    await connector.flush()
    events = [validate(payload) for _, payload in connector.publisher.entries]
    assert [e["message_id"] for e in events] == ["305", "303", "304", "305"]
    assert [e["delivery"] for e in events] == ["live"] + ["historical"] * 3
    assert events[1]["event_type"] == "message.edited"
    assert connector.outbox.cursor(DEMO_SCOPE) == 305


async def test_permissions(bot, connector):
    channel = channel_for(bot)
    channel.permissions_for.return_value.read_message_history = False
    await bot.on_ready()
    await bot.on_raw_message_edit(raw(data={}))
    channel.fetch_message.assert_not_called()
    assert connector.health.source_gaps == 2


def test_settings(monkeypatch):
    monkeypatch.setenv(
        "EYEDUCT_CHANNELS",
        '[{"guild_id":1,"channel_id":2,"after_id":3,"author_ids":[4,5]},{"guild_id":6,"channel_id":7,"after_id":8}]',
    )
    monkeypatch.setenv("EYEDUCT_REDIS_URL", "rediss://example.invalid")
    settings = Settings.from_env()
    assert len(settings.scopes) == 2 and settings.scopes[0].allows(5)
    assert not settings.scopes[0].allows(7) and settings.scopes[1].allows(7)
    assert "example.invalid" not in repr(settings)


@pytest.mark.parametrize(
    "bad",
    [
        "{}",
        "null",
        "[{}]",
        '[{"guild_id":true,"channel_id":2,"after_id":3}]',
        '[{"guild_id":1,"channel_id":2,"after_id":3,"author_ids":[]}]',
    ],
)
def test_invalid_settings(monkeypatch, bad):
    monkeypatch.setenv("EYEDUCT_CHANNELS", bad)
    with pytest.raises(ValueError):
        Settings.from_env()


async def test_configured_lifecycle(tmp_path, monkeypatch):
    from fakeredis.aioredis import FakeRedis

    from eyeduct_discord_connector.config import Streams
    from eyeduct_discord_connector.publishing.streams import RedisPublisher
    from eyeduct_discord_connector.runtime import configured_collector

    settings = Settings(
        Streams(), (DEMO_SCOPE,), tmp_path / "state" / "queue.sqlite", "rediss://example.invalid"
    )
    async with FakeRedis() as redis:
        monkeypatch.setattr(RedisPublisher, "connect", lambda url: RedisPublisher(redis))
        async with configured_collector(settings) as client:
            assert not client.is_ready()
            client.connector.health.connected = True
            await client.on_message(example_message())
        assert client.is_closed()
        assert await redis.xlen(settings.streams.live) == 1


async def test_gateway_replay_before_resumed_cannot_advance_scan_or_enter_live(bot, connector):
    import asyncio

    channel = channel_for(bot)
    channel.name = "sample"
    msg = example_message()
    msg.id = 305
    edit = example_message("changed")
    edit.edited_at = edit.created_at + timedelta(seconds=42)
    started, finish = asyncio.Event(), asyncio.Event()

    async def fetch(message_id):
        started.set()
        await finish.wait()
        return edit

    async def history(*, after, **kwargs):
        assert after.id == DEMO_SCOPE.after_id
        older = example_message()
        older.id = 301
        yield older

    channel.fetch_message = fetch
    channel.history = history
    await bot.on_disconnect()
    await bot.on_message(msg)
    pending = asyncio.create_task(
        bot.on_raw_message_edit(raw(data={"edited_timestamp": edit.edited_at.isoformat()}))
    )
    await asyncio.wait_for(started.wait(), timeout=1)
    await bot.on_raw_message_delete(raw(cached_message=None))
    await bot.on_raw_bulk_message_delete(raw(message_ids={404, 405}, cached_messages=[]))
    assert connector.outbox.cursor(DEMO_SCOPE) == DEMO_SCOPE.after_id
    await bot.on_resumed()
    finish.set()
    await pending
    await bot.on_message(example_message())
    await connector.flush()
    rows = connector.publisher.entries
    assert [key for key, _ in rows] == [connector.streams.playback] * 6 + [connector.streams.live]
    events = [validate(data) for _, data in rows]
    assert [e["delivery"] for e in events] == ["historical"] * 6 + ["live"]
    assert events[1]["channel"] == {"id": "202", "alias": "demo", "name": "sample"}
    assert events[5]["event_type"] == "message.edited"
    assert connector.outbox.cursor(DEMO_SCOPE) == 301


async def test_offline_client_defaults_to_playback(connector):
    bot = DiscordCollector(connector, (DEMO_SCOPE,))
    await bot.on_message(example_message())
    await connector.flush()
    assert connector.publisher.entries[0][0] == connector.streams.playback


async def test_cannot_broaden_recovery_scope(bot):
    with pytest.raises(ValueError, match="unconfigured"):
        await bot.recover(replace(DEMO_SCOPE, after_id=1))


async def test_live_edit_fetched_after_disconnect_is_historical(bot, connector):
    channel = channel_for(bot)
    edited = example_message("updated")
    edited.edited_at = edited.created_at + timedelta(seconds=1)

    async def fetch_message(message_id):
        await bot.on_disconnect()
        connector.health.connected = True
        return edited

    channel.fetch_message = fetch_message
    await bot.on_raw_message_edit(raw(data={"edited_timestamp": edited.edited_at.isoformat()}))
    await connector.flush()
    [(key, payload)] = connector.publisher.entries
    assert key == connector.streams.playback
    assert validate(payload)["delivery"] == "historical"
