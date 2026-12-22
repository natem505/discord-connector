"""Single-process queue. A history cursor and its snapshot commit together."""

import os
import sqlite3
import stat
from collections.abc import Iterable
from pathlib import Path

from ..config import Scope


class Outbox:
    def __init__(self, path: Path | None = None):
        if path is not None:
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            parent = path.parent.stat()
            if parent.st_uid != os.getuid() or parent.st_mode & 0o077 or path.is_symlink():
                raise ValueError("outbox requires a private directory and regular file")
            fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            try:
                info = os.fstat(fd)
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_uid != os.getuid()
                    or info.st_mode & 0o077
                    or info.st_nlink != 1
                ):
                    raise ValueError("insecure outbox file")
            finally:
                os.close(fd)
        self.db = sqlite3.connect(path or ":memory:")
        self.db.executescript("""
            PRAGMA secure_delete=ON;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS pending (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                stream TEXT NOT NULL,
                live INTEGER NOT NULL CHECK(live IN (0,1)),
                payload BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS history (
                guild TEXT, channel TEXT, last_id TEXT NOT NULL,
                PRIMARY KEY(guild, channel)
            );
        """)

    def close(self):
        self.db.close()

    @property
    def pending(self) -> int:
        return self.db.execute("SELECT count(*) FROM pending").fetchone()[0]

    def cursor(self, scope: Scope) -> int:
        row = self.db.execute(
            "SELECT last_id FROM history WHERE guild=? AND channel=?",
            (str(scope.guild_id), str(scope.channel_id)),
        ).fetchone()
        return max(scope.after_id, int(row[0])) if row else scope.after_id

    def enqueue(
        self, stream: str, payload: bytes, *, live: bool, history: tuple[Scope, int] | None = None
    ):
        with self.db:
            self.db.execute(
                "INSERT INTO pending(stream,live,payload) VALUES (?,?,?)", (stream, live, payload)
            )
            if history:
                self._advance(*history)

    def skip_filtered(self, scope: Scope, message_id: int):
        with self.db:
            self._advance(scope, message_id)

    def enqueue_playback(self, stream: str, payloads: Iterable[bytes]):
        """Commit the whole input or roll back, including on a late validation error."""
        with self.db:
            self.db.executemany(
                "INSERT INTO pending(stream,live,payload) VALUES (?,0,?)",
                ((stream, payload) for payload in payloads),
            )

    def replay_pending_live(self, live_stream: str, playback_stream: str):
        """Move pending observations from the configured live key without changing bytes."""
        with self.db:
            self.db.execute(
                "UPDATE pending SET stream=?, live=0 WHERE live=1 AND stream=?",
                (playback_stream, live_stream),
            )

    def _advance(self, scope, message_id):
        if message_id > self.cursor(scope):
            self.db.execute(
                "INSERT OR REPLACE INTO history VALUES (?,?,?)",
                (str(scope.guild_id), str(scope.channel_id), str(message_id)),
            )

    def head(self) -> tuple[int, str, int, bytes] | None:
        return self.db.execute(
            "SELECT seq,stream,live,payload FROM pending ORDER BY seq LIMIT 1"
        ).fetchone()

    def acknowledge(self, seq: int):
        with self.db:
            self.db.execute("DELETE FROM pending WHERE seq=?", (seq,))
