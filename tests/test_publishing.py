import asyncio
from contextlib import closing
from uuid import uuid4

import pytest
from fakeredis.aioredis import FakeRedis

from eyeduct_discord_connector.collector.simulated import DEMO_SCOPE, example_message, simulate
from eyeduct_discord_connector.config import Streams
from eyeduct_discord_connector.publishing.outbox import Outbox
from eyeduct_discord_connector.publishing.streams import MemoryPublisher, RedisPublisher
from eyeduct_discord_connector.serialization.contract import InvalidEvent, validate
from eyeduct_discord_connector.service import Connector, PublicationFailed


async def test_simulation(connector):
    simulate(connector)
    await connector.flush()
    events = [
        validate(payload)
        for stream, payload in connector.publisher.entries
        if stream == connector.streams.playback
    ]
    assert [e["event_type"] for e in events] == [
        "message.created",
        "message.edited",
        "message.deleted",
    ]
    assert {e["delivery"] for e in events} == {"replay"}
    assert len({e["event_id"] for e in events}) == 3
    assert len({e["message_id"] for e in events}) == 1
    assert connector.health.published == 3 and connector.outbox.pending == 0


async def test_xadd_and_playback_isolation(originals):
    async with FakeRedis() as redis:
        with closing(Outbox()) as box:
            service = Connector(box, RedisPublisher(redis), Streams("original", "archive"))
            message = example_message()
            message.delivery = "replay"
            service.capture(message, DEMO_SCOPE, "live")
            for payload in originals:
                service.playback(payload)
            service.capture(message, DEMO_SCOPE, "historical")
            await service.flush()
            live = await redis.xrange("original")
            assert len(live) == 1
            assert set(live[0][1]) == {b"payload"}
            assert validate(live[0][1][b"payload"])["delivery"] == "live"
            archive = await redis.xrange("archive")
            assert [fields for _, fields in archive[:-1]] == [{b"payload": p} for p in originals]
            assert validate(archive[-1][1][b"payload"])["delivery"] == "historical"


class LostAck(MemoryPublisher):
    async def publish(self, stream, payload):
        await super().publish(stream, payload)
        raise TimeoutError("do not log this provider detail")


async def test_lost_ack_restart_and_cursor(tmp_path, caplog):
    path = tmp_path / "private" / "outbox.sqlite"
    transport = LostAck()
    with closing(Outbox(path)) as box:
        service = Connector(box, transport)
        service.capture(
            example_message("untrusted data"), DEMO_SCOPE, "historical", history_scan=True
        )
        with pytest.raises(PublicationFailed, match="retained"):
            await service.flush(attempts=2, delay=0)
        assert box.pending == 1 and service.health.blocked
        assert service.health.failed_attempts == 2
        assert not path.stat().st_mode & 0o077
    assert "untrusted data" not in caplog.text
    assert "provider detail" not in caplog.text
    with closing(Outbox(path)) as box:
        assert box.cursor(DEMO_SCOPE) == 303
        service = Connector(box, MemoryPublisher())
        await service.flush()
        assert box.pending == 0
        assert transport.entries == service.publisher.entries * 2
        assert not service.health.blocked
    with closing(Outbox(path)) as box:
        assert box.pending == 0 and box.cursor(DEMO_SCOPE) == 303


async def test_corrupt_or_rerouted_entry_stays_pending(connector, originals):
    connector.playback(originals[0])
    connector.streams = Streams("new-live", "new-archive")
    with pytest.raises(InvalidEvent):
        await connector.flush()
    assert connector.outbox.pending == 1 and not connector.publisher.entries
    connector.streams = Streams()
    connector.outbox.db.execute("UPDATE pending SET payload=?", (b"invalid",))
    with pytest.raises(InvalidEvent):
        await connector.flush()
    assert connector.outbox.pending == 1 and not connector.publisher.entries


async def test_worker_wakes_and_handles_concurrent_flush(connector):
    task = asyncio.create_task(connector.deliver())
    try:
        await asyncio.sleep(0)
        simulate(connector)
        await asyncio.sleep(0)
        assert connector.outbox.pending == 0
        simulate(connector)
        await asyncio.gather(connector.flush(), connector.flush())
        assert len(connector.publisher.entries) == 6
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


def test_unsafe_never_queued(connector):
    marker = str(uuid4())
    service = Connector(connector.outbox, connector.publisher, secrets=(marker,))
    with pytest.raises(InvalidEvent) as exc:
        service.capture(example_message(marker), DEMO_SCOPE, "historical")
    assert marker not in str(exc.value)
    assert (
        connector.outbox.pending == 0 and connector.outbox.cursor(DEMO_SCOPE) == DEMO_SCOPE.after_id
    )


def test_transport_configuration():
    with pytest.raises(ValueError):
        Streams("same", "same")
    for value in ("redis://example.invalid", "rediss://example.invalid?ssl_cert_reqs=none"):
        with pytest.raises(ValueError):
            RedisPublisher.connect(value)


async def test_manual_demo_retries_its_own_queue(monkeypatch, tmp_path):
    from eyeduct_discord_connector.__main__ import demo

    class DemoRedis(LostAck):
        async def aclose(self):
            pass

    outbox = tmp_path / "private" / "operational.sqlite"
    monkeypatch.setenv("EYEDUCT_REDIS_URL", "rediss://example.invalid")
    monkeypatch.setenv("EYEDUCT_OUTBOX", str(outbox))
    monkeypatch.setenv("EYEDUCT_PLAYBACK_STREAM", Streams.playback)
    monkeypatch.setenv("EYEDUCT_CHANNELS", "[]")
    failed = DemoRedis()
    monkeypatch.setattr(RedisPublisher, "connect", lambda url: failed)
    with pytest.raises(PublicationFailed):
        await demo(True)
    assert not outbox.exists()
    async with FakeRedis() as redis:
        monkeypatch.setattr(RedisPublisher, "connect", lambda url: RedisPublisher(redis))
        await demo(True)
        entries = await redis.xrange(Streams.playback)
        assert len(entries) == 3
        assert failed.entries == [(Streams.playback, entries[0][1][b"payload"])] * 3
        assert not outbox.exists()


@pytest.mark.parametrize("bad_record", [b"", b"invalid", b" " * (256 * 1024 + 1)])
def test_archive_rolls_back_on_invalid_line(connector, originals, tmp_path, bad_record):
    archive = tmp_path / "archive.jsonl"
    archive.write_bytes(originals[0] + b"\n" + bad_record + b"\n")
    with pytest.raises(InvalidEvent):
        connector.playback_file(archive)
    assert connector.outbox.pending == 0


async def test_playback_only_rejects_pending_live(connector):
    connector.capture(example_message(), DEMO_SCOPE, "live")
    playback = Connector(connector.outbox, connector.publisher, playback_only=True)
    with pytest.raises(InvalidEvent):
        await playback.flush()
    assert connector.outbox.pending == 1
    assert not connector.publisher.entries


def test_reserved_live_key_cannot_be_playback():
    with pytest.raises(ValueError):
        Streams("other-live", Streams.live)


async def test_cancelled_append_retains_payload_for_restart(tmp_path, originals):
    appended = asyncio.Event()
    path = tmp_path / "private" / "queue.sqlite"

    class Interrupted(MemoryPublisher):
        async def publish(self, stream, payload):
            await super().publish(stream, payload)
            appended.set()
            await asyncio.Future()

    first = Interrupted()
    with closing(Outbox(path)) as box:
        service = Connector(box, first)
        service.playback(originals[0])
        flushing = asyncio.create_task(service.flush())
        await asyncio.wait_for(appended.wait(), timeout=1)
        flushing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await flushing
        assert box.pending == 1

    with closing(Outbox(path)) as box:
        restarted = Connector(box, MemoryPublisher())
        await restarted.flush()
        assert restarted.publisher.entries == first.entries
        assert box.pending == 0


def test_finalized_stream_keys_cannot_be_overridden(monkeypatch):
    from eyeduct_discord_connector.config import Settings

    monkeypatch.setenv("EYEDUCT_PLAYBACK_STREAM", "custom-playback")
    with pytest.raises(ValueError, match="fixed live and playback keys"):
        Settings.from_env()


async def test_restarted_live_backlog_is_replayed_with_original_bytes(tmp_path):
    path = tmp_path / "state" / "outbox.sqlite"
    with closing(Outbox(path)) as box:
        original = Connector(box, MemoryPublisher())
        original.capture(example_message(), DEMO_SCOPE, "live")
        _, stream, _, payload = box.head()
        assert stream == Streams.live

    with closing(Outbox(path)) as box:
        restarted = Connector(box, MemoryPublisher())
        await restarted.flush()
        assert restarted.publisher.entries == [(Streams.playback, payload)]
        assert validate(payload)["delivery"] == "live"


async def test_failed_live_append_retries_on_playback(connector):
    class FirstAckLost(MemoryPublisher):
        async def publish(self, stream, payload):
            await super().publish(stream, payload)
            if len(self.entries) == 1:
                raise TimeoutError

    connector.publisher = FirstAckLost()
    connector.capture(example_message(), DEMO_SCOPE, "live")
    await connector.flush(delay=0)
    first, retry = connector.publisher.entries
    assert (first[0], retry[0]) == (Streams.live, Streams.playback)
    assert first[1] == retry[1]
    assert connector.outbox.pending == 0


async def test_redis_append_enforces_byte_limit(originals):
    from eyeduct_discord_connector.serialization.contract import MAX_BYTES

    async with FakeRedis() as redis:
        publisher = RedisPublisher(redis)
        exact = originals[0].ljust(MAX_BYTES)
        await publisher.publish(Streams.playback, exact)
        with pytest.raises(InvalidEvent):
            await publisher.publish(Streams.playback, exact + b" ")
        assert [fields for _, fields in await redis.xrange(Streams.playback)] == [
            {b"payload": exact}
        ]
