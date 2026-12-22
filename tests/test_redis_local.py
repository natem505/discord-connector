"""Optional integration test using a fresh server, never an existing endpoint."""

import asyncio
import shutil
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from uuid import uuid4

import pytest
from redis.exceptions import NoPermissionError

from eyeduct_discord_connector.collector.bot import DiscordCollector
from eyeduct_discord_connector.collector.simulated import DEMO_SCOPE, example_message, simulate
from eyeduct_discord_connector.publishing.outbox import Outbox
from eyeduct_discord_connector.publishing.streams import RedisPublisher
from eyeduct_discord_connector.serialization.contract import validate
from eyeduct_discord_connector.service import Connector


@pytest.mark.skipif(not shutil.which("redis-server"), reason="requires local redis-server")
async def test_private_streams(originals, tmp_path):
    with TemporaryDirectory(dir="/tmp") as directory, closing(Outbox()) as box:
        socket = Path(directory) / "stream.sock"
        server = await asyncio.create_subprocess_exec(
            "redis-server",
            "--port",
            "0",
            "--unixsocket",
            str(socket),
            "--unixsocketperm",
            "700",
            "--save",
            "",
            "--appendonly",
            "no",
            "--logfile",
            str(Path(directory) / "server.log"),
            cwd=directory,
        )
        producer = None
        publisher = RedisPublisher.connect(f"unix://{socket}")
        try:
            async with asyncio.timeout(5):
                while not socket.exists():
                    assert server.returncode is None, (Path(directory) / "server.log").read_text()
                    await asyncio.sleep(0.02)
            password = uuid4().hex
            await publisher.client.acl_setuser(
                "producer",
                enabled=True,
                passwords=["+" + password],
                keys=["eyeduct:messages:v1:playback"],
                commands=["+xadd"],
            )
            producer = RedisPublisher.connect(f"unix://producer:{password}@{socket}")
            service = Connector(box, producer)
            fixture = tmp_path / "events.jsonl"
            fixture.write_bytes(b"\n".join(originals) + b"\n")
            service.playback_file(fixture)
            collector = DiscordCollector(service, (DEMO_SCOPE,))

            async def history(**kwargs):
                yield example_message("missed by gateway")

            collector.get_channel = lambda channel_id: SimpleNamespace(
                guild=SimpleNamespace(id=DEMO_SCOPE.guild_id, me=object()),
                permissions_for=lambda member: SimpleNamespace(
                    view_channel=True, read_message_history=True
                ),
                history=history,
            )
            await collector.on_ready()
            await collector.on_disconnect()
            await collector.on_message(example_message("gateway catch-up"))
            simulate(service)
            await service.flush()
            assert await publisher.client.xlen(service.streams.live) == 0
            playback = await publisher.client.xrange(service.streams.playback)
            assert [
                validate(fields[b"payload"])["delivery"] for _, fields in playback[len(originals) :]
            ] == ["historical"] * 2 + ["replay"] * 3
            assert [fields for _, fields in playback[: len(originals)]] == [
                {b"payload": payload} for payload in originals
            ]
            assert playback[0][0] != playback[1][0]
            with pytest.raises(NoPermissionError):
                await producer.client.xrange(service.streams.playback)
            with pytest.raises(NoPermissionError):
                await producer.publish(service.streams.live, originals[0])
            with pytest.raises(NoPermissionError):
                await producer.client.xtrim(service.streams.playback, maxlen=1)
            with pytest.raises(NoPermissionError):
                await producer.publish("other:stream", originals[0])
        finally:
            if server.returncode is None:
                server.terminate()
            await asyncio.wait_for(server.wait(), timeout=5)
            await publisher.aclose()
            if producer is not None:
                await producer.aclose()
