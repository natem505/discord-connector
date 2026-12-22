"""Run the authorized bot, or check Discord authentication without collecting messages."""

import argparse
import asyncio
import logging
import os
import re
import signal
import stat
from pathlib import Path

import discord

from .config import Settings
from .runtime import configured_collector

TOKEN_NAME = "DISCORD_BOT_TOKEN"


class CredentialError(ValueError):
    """A credential setup error with no secret material."""


def load_bot_token(path: Path) -> str:
    try:
        parent = path.parent.lstat()
        if (
            not stat.S_ISDIR(parent.st_mode)
            or stat.S_IMODE(parent.st_mode) != 0o700
            or parent.st_uid != os.getuid()
        ):
            raise CredentialError("The credential directory must be owned by you with mode 700.")
        with open(
            path,
            encoding="utf-8",
            opener=lambda name, flags: os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK),
        ) as file:
            info = os.fstat(file.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.getuid()
            ):
                raise CredentialError(
                    "The credential file must be a private regular file with mode 600."
                )
            contents = file.read(8193)
            if len(contents) > 8192:
                raise CredentialError("runtime.env is too large.")
    except (OSError, UnicodeError):
        raise CredentialError("Cannot read the local runtime.env credential file.") from None

    entries = [
        line.strip()
        for line in contents.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    if len(entries) != 1 or not entries[0].startswith(f"{TOKEN_NAME}="):
        raise CredentialError("runtime.env must contain one DISCORD_BOT_TOKEN assignment.")
    token = entries[0].partition("=")[2]
    if not token:
        raise CredentialError("Set DISCORD_BOT_TOKEN in runtime.env before connecting.")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", token):
        raise CredentialError("Enter the raw Discord bot token without quotes or a prefix.")
    return token


async def run(*, check: bool):
    token = os.environ[TOKEN_NAME]
    if check:
        async with discord.Client(intents=discord.Intents.none()) as client:
            await client.login(token)
        print("Discord bot authentication succeeded.")
        return

    async with configured_collector(Settings.from_env(), protected_values=(token,)) as client:
        loop = asyncio.get_running_loop()
        task = asyncio.create_task(client.start(token))
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, task.cancel)
        try:
            await task
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
        finally:
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(sig)
            await client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="check Discord authentication only")
    args = parser.parse_args()

    for name in ("discord", "redis", "aiohttp", "asyncio"):
        logger = logging.getLogger(name)
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
    try:
        path = Path.home() / ".config" / "eyeduct-discord-connector" / "runtime.env"
        os.environ[TOKEN_NAME] = load_bot_token(path)
        asyncio.run(run(check=args.check))
    except CredentialError as exc:
        raise SystemExit(str(exc)) from None
    except discord.LoginFailure:
        raise SystemExit("Discord rejected the bot token.") from None
    except Exception:  # noqa: BLE001 - provider and runtime exceptions may contain secrets
        raise SystemExit(
            "Connector failed. Check authorization, configuration and connectivity."
        ) from None
    finally:
        os.environ.pop(TOKEN_NAME, None)


if __name__ == "__main__":
    main()
