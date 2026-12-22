import os
from contextlib import asynccontextmanager
from uuid import uuid4

import discord
import pytest

from eyeduct_discord_connector import launcher


@pytest.fixture
def runtime_file(tmp_path):
    directory = tmp_path / "runtime"
    directory.mkdir(mode=0o700)
    path = directory / "runtime.env"
    path.touch(mode=0o600)
    return path


def test_load_token_from_private_file(runtime_file):
    marker = uuid4().hex
    runtime_file.write_text(f"# comment\nDISCORD_BOT_TOKEN={marker}\n")
    assert launcher.load_bot_token(runtime_file) == marker
    runtime_file.chmod(0o644)
    with pytest.raises(launcher.CredentialError, match="600"):
        launcher.load_bot_token(runtime_file)
    runtime_file.chmod(0o600)
    runtime_file.parent.chmod(0o755)
    with pytest.raises(launcher.CredentialError, match="700"):
        launcher.load_bot_token(runtime_file)


def test_refuse_empty_or_shell_content(runtime_file):
    runtime_file.write_text("DISCORD_BOT_TOKEN=\n")
    with pytest.raises(launcher.CredentialError, match="before connecting"):
        launcher.load_bot_token(runtime_file)
    runtime_file.write_text("DISCORD_BOT_TOKEN=$(echo invalid)\n")
    with pytest.raises(launcher.CredentialError, match="raw Discord bot token"):
        launcher.load_bot_token(runtime_file)


def test_refuse_symlink(runtime_file):
    alias = runtime_file.with_name("link.env")
    alias.symlink_to(runtime_file)
    with pytest.raises(launcher.CredentialError, match="Cannot read"):
        launcher.load_bot_token(alias)


async def test_check_logs_in_without_gateway_or_publisher(monkeypatch, capsys):
    marker = uuid4().hex
    monkeypatch.setenv(launcher.TOKEN_NAME, marker)
    received = []

    async def login(self, token):
        received.append(token)

    def unexpected(*args, **kwargs):
        pytest.fail("authentication check must not start collector runtime")

    monkeypatch.setattr(discord.Client, "login", login)
    monkeypatch.setattr(launcher, "configured_collector", unexpected)
    await launcher.run(check=True)
    assert received == [marker]
    assert capsys.readouterr().out == "Discord bot authentication succeeded.\n"


async def test_runtime_receives_token_and_protects_it_from_payloads(monkeypatch):
    marker = uuid4().hex
    monkeypatch.setenv(launcher.TOKEN_NAME, marker)
    started = []

    class Bot:
        async def start(self, token):
            started.append(token)

        async def close(self):
            pass

    @asynccontextmanager
    async def configured_collector(settings, *, protected_values):
        assert protected_values == (marker,)
        assert os.environ[launcher.TOKEN_NAME] == marker
        yield Bot()

    monkeypatch.setattr(launcher, "configured_collector", configured_collector)
    await launcher.run(check=False)
    assert started == [marker]


def test_main_loads_file_and_redacts_failures(tmp_path, monkeypatch, capsys):
    marker = uuid4().hex
    directory = tmp_path / ".config" / "eyeduct-discord-connector"
    directory.mkdir(mode=0o700, parents=True)
    path = directory / "runtime.env"
    path.touch(mode=0o600)
    path.write_text(f"DISCORD_BOT_TOKEN={marker}\n")
    monkeypatch.setattr(launcher.Path, "home", lambda: tmp_path)
    monkeypatch.setattr("sys.argv", ["launcher", "--check"])
    monkeypatch.setenv(launcher.TOKEN_NAME, "ignored")

    async def fail(*, check):
        assert check and os.environ[launcher.TOKEN_NAME] == marker
        raise RuntimeError(marker)

    monkeypatch.setattr(launcher, "run", fail)
    with pytest.raises(SystemExit, match="Connector failed") as error:
        launcher.main()
    assert marker not in str(error.value)
    assert marker not in capsys.readouterr().err
    assert launcher.TOKEN_NAME not in os.environ
