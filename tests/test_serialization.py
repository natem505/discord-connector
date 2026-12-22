import json
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace as Object

import discord
import pytest

from eyeduct_discord_connector.collector.simulated import example_message
from eyeduct_discord_connector.serialization.contract import (
    MAX_BYTES,
    InvalidEvent,
    encode,
    validate,
)
from eyeduct_discord_connector.serialization.messages import snapshot, tombstone

NOW = datetime(2026, 10, 16, tzinfo=UTC)


def project(message):
    return validate(snapshot(message, "live", observed=NOW))


def test_fixture_contract_and_order(originals):
    events = [validate(line) for line in originals]
    assert len(events) == 10
    assert events[0] == events[1]
    assert events[3]["edited_at"] > events[4]["edited_at"]
    assert events[9]["event_type"] == "message.deleted"
    assert [json.loads(encode(e)) for e in events] == events


def test_exact_text_and_identity():
    message = example_message()
    message.created_at = message.created_at.astimezone(timezone(timedelta(hours=-5)))
    message.session = object()
    message.channel.headers = object()
    created = project(message)
    assert created["content"] == message.content
    assert created["created_at"] == "2026-10-01T09:15:00.123456Z"
    assert created["ingested_at"] == "2026-10-16T00:00:00Z"
    assert created["author"] == {
        "id": "404",
        "username": "example",
        "display_name": "Example",
        "discriminator": "0042",
        "is_bot": False,
        "is_webhook": False,
    }
    assert created["channel"] == {"id": "202", "name": "sample"}
    assert "session" not in created
    message.edited_at = message.created_at + timedelta(seconds=1)
    message.content = ""
    edited = project(message)
    assert edited["event_type"] == "message.edited"
    assert edited["edited_at"] == "2026-10-01T09:15:01.123456Z"
    assert edited["event_id"] != created["event_id"]
    for key in ("source", "message_id", "workspace_id", "channel", "author", "created_at"):
        assert edited[key] == created[key]


def test_webhook_and_ordered_rich_embeds():
    message = example_message("")
    message.author.bot = True
    message.webhook_id = 42
    first = discord.Embed(title="First", description="**text**", color=0, timestamp=NOW)
    first.set_author(name="Unverified", url="https://example.invalid")
    first.add_field(name="X", value="A", inline=True).add_field(name="X", value="B", inline=False)
    first.set_footer(text="Footer")
    message.embeds = [
        first,
        discord.Embed.from_dict({"title": "Second", "fields": [{"name": "Y", "value": "C"}]}),
    ]
    event = project(message)
    assert event["content"] == ""
    assert event["author"]["is_webhook"] and event["author"]["is_bot"]
    assert event["embeds"] == [
        {
            "title": "First",
            "type": "rich",
            "description": "**text**",
            "color": 0,
            "timestamp": "2026-10-16T00:00:00Z",
            "author": {"name": "Unverified"},
            "footer": "Footer",
            "fields": [
                {"name": "X", "value": "A", "inline": True},
                {"name": "X", "value": "B", "inline": False},
            ],
        },
        {"title": "Second", "fields": [{"name": "Y", "value": "C"}]},
    ]


def test_attachment_only():
    message = example_message("")
    message.attachments = [
        Object(
            id=10,
            filename="SPOILER_image.png",
            size=512,
            width=200,
            height=100,
            description="Caption",
            content_type="image/png",
            is_spoiler=lambda: True,
            url="https://example.invalid",
            proxy_url=object(),
            read=lambda: pytest.fail("download"),
        )
    ]
    assert project(message)["attachments"] == [
        {
            "id": "10",
            "filename": "SPOILER_image.png",
            "size_bytes": 512,
            "width": 200,
            "height": 100,
            "description": "Caption",
            "content_type": "image/png",
            "is_spoiler": True,
        }
    ]


@pytest.mark.parametrize(
    ("kind", "msg_type", "ref_type"),
    [
        ("reply", "reply", "default"),
        ("reference", "default", "default"),
        ("forward", "default", "forward"),
    ],
)
def test_mentions_and_reference(kind, msg_type, ref_type):
    message = example_message("See <@12> <@&13> <#14> @here")
    message.mentions = [Object(id=12)]
    message.raw_role_mentions = [13]
    message.raw_channel_mentions = [14]
    message.mention_everyone = True
    message.type = Object(name=msg_type)
    message.reference = Object(
        message_id=42, guild_id=101, channel_id=202, type=Object(name=ref_type), resolved=message
    )
    event = project(message)
    assert event["reference"] == {
        "kind": kind,
        "message_id": "42",
        "workspace_id": "101",
        "channel_id": "202",
    }
    assert event["mentions"] == {
        "user_ids": ["12"],
        "role_ids": ["13"],
        "channel_ids": ["14"],
        "everyone": False,
        "here": True,
    }
    message.content = "@everyone"
    assert project(message)["mentions"]["everyone"]
    message.mention_everyone = False
    assert not project(message)["mentions"]["everyone"]


def test_tombstone():
    event = validate(tombstone(1, 2, 3, "live", observed=NOW))
    assert set(event) == {
        "channel",
        "message_id",
        "workspace_id",
        "source",
        "delivery",
        "ingested_at",
        "event_type",
        "schema_version",
        "event_id",
    }
    assert validate(tombstone(1, 2, 3, "replay", observed=NOW, deleted_at=NOW))[
        "deleted_at"
    ].endswith("Z")
    with pytest.raises(InvalidEvent):
        encode({**event, "content": "invalid"})


@pytest.mark.parametrize(
    "changes",
    [
        {"schema_version": "2.0"},
        {"unknown": False},
        {"message_id": 1},
        {"delivery": None},
        {"channel": {"id": "1", "url": "invalid"}},
        {"created_at": "2026-02-30T00:00:00Z"},
        {"created_at": "2026-10-16T00:00:00+01:00"},
        {"event_type": "message.edited"},
        {"event_type": "message.edited", "edited_at": "2025-12-31T23:59:59Z"},
        {"embeds": [{"timestamp": "2026-13-01T00:00:00Z"}]},
        {"content": "https://cdn.discordapp.com/attachments/placeholder"},
        {"content": "Authorization: [withheld]"},
    ],
)
def test_reject_invalid(originals, changes):
    with pytest.raises(InvalidEvent):
        encode({**validate(originals[0]), **changes})


def test_byte_boundary_and_malformed_json(originals):
    exact = originals[0].ljust(MAX_BYTES)
    validate(exact)
    for payload in (
        exact + b" ",
        b"\xff",
        b"",
        originals[0].replace(b'"id":', b'"id":"x","id":', 1),
        originals[0].replace(b'"live"', b"NaN"),
        originals[0].replace(b"River", rb"\ud800"),
    ):
        with pytest.raises(InvalidEvent):
            validate(payload)
    with pytest.raises(InvalidEvent):
        project(example_message("🌱" * (MAX_BYTES // 4)))


def test_reject_incomplete_or_naive():
    message = example_message()
    message.created_at = NOW.replace(tzinfo=None)
    with pytest.raises(InvalidEvent):
        project(message)
    with pytest.raises(InvalidEvent):
        project(Object(content="only a patch"))


def test_sdk_message_matches_first_fixture(originals):
    expected = validate(originals[0])
    author, channel = expected["author"], expected["channel"]
    sdk = discord.Client(intents=discord.Intents.none())
    message = discord.Message(
        state=sdk._connection,
        channel=Object(
            id=int(channel["id"]),
            name=channel["name"],
            guild=Object(id=int(expected["workspace_id"])),
        ),
        data={
            "id": expected["message_id"],
            "type": 0,
            "content": expected["content"],
            "author": {
                "id": author["id"],
                "username": author["username"],
                "global_name": author["display_name"],
                "discriminator": author["discriminator"],
                "avatar": None,
            },
            "mentions": [],
            "mention_roles": expected["mentions"]["role_ids"],
            "mention_everyone": True,
            "embeds": [],
            "attachments": [],
        },
    )
    actual = validate(
        snapshot(
            message,
            "live",
            observed=datetime.fromisoformat(expected["ingested_at"]),
            alias=channel["alias"],
        )
    )
    assert actual.pop("event_id") != expected.pop("event_id")
    assert datetime.fromisoformat(actual.pop("ingested_at")) == datetime.fromisoformat(
        expected.pop("ingested_at")
    )
    assert actual == {**expected, "embeds": [], "attachments": [], "reference": None}


def test_no_newlines_in_source_identifiers(originals):
    with pytest.raises(InvalidEvent):
        encode({**validate(originals[0]), "message_id": "123\n"})
