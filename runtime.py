"""Composition for an authorized host. Only the host can start the Discord connection."""

import asyncio
from contextlib import aclosing, asynccontextmanager, closing

from .collector.bot import DiscordCollector
from .config import Settings
from .publishing.outbox import Outbox
from .publishing.streams import RedisPublisher
from .service import Connector


@asynccontextmanager
async def configured_collector(settings: Settings, *, protected_values: tuple[str, ...] = ()):
    """Open local state and publisher, drain pending entries, and supply an unconnected bot."""
    if not settings.scopes or not settings.outbox or not settings.redis_url:
        raise ValueError("scopes, durable outbox and Redis URL required")
    with closing(Outbox(settings.outbox)) as box:
        async with aclosing(RedisPublisher.connect(settings.redis_url)) as publisher:
            service = Connector(
                box,
                publisher,
                settings.streams,
                secrets=(*protected_values, *settings.protected_values()),
            )
            async with DiscordCollector(service, settings.scopes) as client:
                async with asyncio.TaskGroup() as group:
                    worker = group.create_task(service.deliver())
                    try:
                        yield client
                    finally:
                        worker.cancel()
                await service.flush()
