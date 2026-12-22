from contextlib import closing
from pathlib import Path

import discord
import pytest

from eyeduct_discord_connector.publishing.outbox import Outbox
from eyeduct_discord_connector.publishing.streams import MemoryPublisher
from eyeduct_discord_connector.service import Connector


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    async def forbidden(*args, **kwargs):
        pytest.fail("Discord network access forbidden")

    for method in ("login", "connect", "start"):
        monkeypatch.setattr(discord.Client, method, forbidden)
    monkeypatch.setattr(discord.http.HTTPClient, "request", forbidden)


@pytest.fixture
def connector():
    with closing(Outbox()) as box:
        yield Connector(box, MemoryPublisher())


@pytest.fixture(scope="session")
def originals():
    return (Path(__file__).parents[1] / "fixtures/messages.jsonl").read_bytes().splitlines()
