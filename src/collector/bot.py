"""Supported bot callbacks. Construction does not log in or open a connection."""

import asyncio
from datetime import UTC, datetime

import discord

from ..config import Scope
from ..serialization.messages import Delivery
from ..service import Connector


class DiscordCollector(discord.Client):
    def __init__(self, connector: Connector, scopes: tuple[Scope, ...]):
        self.scopes = {(scope.guild_id, scope.channel_id): scope for scope in scopes}
        if not scopes or len(scopes) != len(self.scopes):
            raise ValueError("unique channel scopes required")
        intents = discord.Intents.none()
        intents.guilds = intents.guild_messages = intents.message_content = True
        super().__init__(intents=intents)
        self.connector = connector
        self._recovery = asyncio.Lock()
        self._disconnects = 0

    async def on_error(self, event_method, /, *args, **kwargs):
        # discord.py normally logs the exception, which may contain provider data.
        self.connector.health.gap()

    async def on_disconnect(self):
        self.connector.health.connected = False
        self._disconnects += 1
        self.connector.replay_pending_live()

    def _gateway_delivery(self) -> Delivery:
        # Gateway replays missed dispatches before RESUMED. Fail closed before READY too.
        return "live" if self.connector.health.connected else "historical"

    async def on_ready(self):
        self.connector.health.connected = True
        async with self._recovery:
            for scope in self.scopes.values():
                try:
                    await self.recover(scope)
                except Exception:  # noqa: BLE001 - provider error boundary
                    # Keep this cursor at the last committed item. Other channels can progress.
                    self.connector.health.gap()

    async def on_resumed(self):
        await self.on_ready()

    def _channel(self, scope):
        channel = self.get_channel(scope.channel_id)
        if channel is None or channel.guild.id != scope.guild_id:
            raise ValueError("unavailable channel")
        permissions = channel.permissions_for(channel.guild.me)
        if not (permissions.view_channel and permissions.read_message_history):
            raise ValueError("unavailable history")
        return channel

    async def recover(self, scope: Scope):
        if self.scopes.get((scope.guild_id, scope.channel_id)) != scope:
            raise ValueError("unconfigured history scope")
        channel = self._channel(scope)
        after = discord.Object(id=self.connector.outbox.cursor(scope))
        async for message in channel.history(after=after, oldest_first=True, limit=None):
            self.connector.capture(message, scope, "historical", history_scan=True)

    async def on_message(self, message):
        if message.guild is None:
            return
        scope = self.scopes.get((message.guild.id, message.channel.id))
        if scope:
            self.connector.capture(message, scope, self._gateway_delivery())

    async def on_raw_message_edit(self, payload):
        scope = self.scopes.get((payload.guild_id, payload.channel_id))
        if not scope:
            return
        observed = datetime.now(UTC)
        delivery = self._gateway_delivery()
        disconnects = self._disconnects
        try:
            # Never merge a patch into stale cached data. Reject races with later revisions.
            message = await self._channel(scope).fetch_message(payload.message_id)
            timestamp = payload.data.get("edited_timestamp")
            if (
                message.id != payload.message_id
                or message.edited_at is None
                or (
                    timestamp is not None and datetime.fromisoformat(timestamp) != message.edited_at
                )
            ):
                self.connector.health.gap()
                return
            if timestamp is None or self._disconnects != disconnects:
                delivery = "historical"
            self.connector.capture(message, scope, delivery, observed=observed)
        except (discord.HTTPException, OSError, ValueError, TypeError):
            self.connector.health.gap()

    def _delete(self, scope, message_id, cached):
        channel = self.get_channel(scope.channel_id)
        if channel is None and cached is not None:
            channel = cached.channel
        self.connector.delete(
            scope,
            message_id,
            self._gateway_delivery(),
            author_id=cached.author.id if cached else None,
            channel_name=getattr(channel, "name", None),
        )

    async def on_raw_message_delete(self, payload):
        scope = self.scopes.get((payload.guild_id, payload.channel_id))
        if scope:
            self._delete(scope, payload.message_id, payload.cached_message)

    async def on_raw_bulk_message_delete(self, payload):
        scope = self.scopes.get((payload.guild_id, payload.channel_id))
        if scope:
            cached = {message.id: message for message in payload.cached_messages}
            for message_id in sorted(payload.message_ids):
                self._delete(scope, message_id, cached.get(message_id))
