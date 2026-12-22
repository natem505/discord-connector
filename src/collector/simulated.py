"""Synthetic Discord-shaped objects, with no session, credentials or network."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace as Object

from ..config import Scope
from ..service import Connector

DEMO_SCOPE = Scope(101, 202, after_id=300, alias="demo")


def example_message(content: str = "**Unmodified**  text 🌱\r\nSecond line") -> Object:
    return Object(
        id=303,
        guild=Object(id=101),
        channel=Object(id=202, name="sample"),
        author=Object(
            id=404, name="example", display_name="Example", discriminator="0042", bot=False
        ),
        created_at=datetime(2026, 10, 1, 9, 15, 0, 123456, tzinfo=UTC),
        edited_at=None,
        content=content,
        webhook_id=None,
        embeds=[],
        attachments=[],
        mentions=[],
        raw_role_mentions=[],
        raw_channel_mentions=[],
        mention_everyone=False,
        reference=None,
        type=Object(name="default"),
    )


def simulate(connector: Connector):
    message = example_message()
    connector.capture(message, DEMO_SCOPE, "replay")
    message.content = "Updated example"
    message.edited_at = message.created_at + timedelta(minutes=1)
    connector.capture(message, DEMO_SCOPE, "replay")
    connector.delete(DEMO_SCOPE, message.id, "replay")
