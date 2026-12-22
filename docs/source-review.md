# Reference implementation review

The paths below are relative to the local, ignored `examples/` directory. No source code was copied, executed or imported from these projects. The package installs released libraries through Python dependencies.

## DiscordAlertsTrader (DAT)

The supplied `DiscordAlertsTrader-main/LICENSE` is BSD 3-Clause. Retain the required notices and conditions if code is ever redistributed. The following observations informed a separate implementation.

| Location under `DiscordAlertsTrader-main/` | Useful pattern and boundary |
| --- | --- |
| `DiscordAlertsTrader/discord_bot.py` · `DiscordBot.__init__`, `load_data`, `close_bot`, `on_ready`, module entry point and `gui.py` | Async client lifecycle and configured channel IDs. DAT starts with `run`, loads CSV history and couples callbacks to tracking, threads and GUI state. Keep lifecycle and history separate from downstream applications. |
| `discord_bot.py` · `on_message`, `split_strip`, `new_msg_acts` | Early filtering. DAT allows channel **or** name/discriminator subscription, handles commands, mutates content, skips empty posts and logs bodies. Require a guild/channel pair, optionally narrow by author ID, preserve empty content. Its edit handler is commented out. |
| `discord_bot.py` · `load_previous_msgs` | `get_channel` and async `history(after=..., oldest_first=True)`. DAT starts from a CSV date and skips empty histories. Use an explicit initial snowflake, transactional per-channel cursors and full pagination. |
| `DiscordAlertsTrader/server_alert_formatting.py` · `MessageCopy`, `AuthorCopy`, `ChannelCopy`, `GuildCopy` | Copy selected creation time, channel/guild IDs, author name, discriminator, ID, bot status, content and ordered embeds. Add original message ID, edit time, webhook status, display name and other v1 metadata. Skip formatting functions. |
| Same module · `EmbedCopy`, `EmbedFieldCopy` | Preserve title, description, author and ordered name/value pairs. Add inline, footer, color, type and timestamp. Treat embed authors as unverified labels. |
| `tests/mock_discord_message.py` · `serialize_message`, `save_message`, `load_message`, `make_message` and `tests/test_discord_bot.py` · `test_new_msg_acts_from_discord_msg` | Exercise a callback using a synthetic object. DAT's minimal serializer omits much of v1 and the test asserts portfolio changes. Our tests assert bytes, metadata, scope and transport behavior. |
| `DiscordAlertsTrader/port_sim.py` · `custom_msg_fromdict`, `CustomMessage`, `CustomChannel`, `CustomUser`, `Customembed` | Nested object shape only. The mock loader's constructor arguments and embed initialization in this snapshot are inconsistent. |

DAT lists `discord.py-self`, `discord-webhook`, pandas, GUI and trading packages. None are adopted. The supported bot distribution also imports as `discord`, so keep the connector environment isolated.

## Other references

- `AutoScalper-main/test_discord_token.py` uses dotenv and a direct requests call to the user endpoint. The supplied `src/` contains no reusable Discord collector. No root license was apparent. No reuse.
- `discord.py-master` (MIT) informed the use of `discord.Client`, `Intents`, `Message`, `MessageReference`, `Embed`, `Attachment`, raw update/delete models, `Messageable.fetch_message` and `Messageable.history`. See `discord/{client,message,embeds,raw_models,state,abc}.py` and the [callback reference](https://discordpy.readthedocs.io/en/stable/api.html#discord.on_raw_message_edit).
- `redis-py-master` (MIT) provides the async `Redis.from_url` and `aclose` lifecycle in `redis/asyncio/client.py` and `xadd` in `redis/commands/core.py`. Use the [Redis XADD mapping](https://redis.io/docs/latest/commands/xadd/) behind the publisher protocol.
