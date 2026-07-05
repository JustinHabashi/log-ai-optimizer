"""Asyncio file tailer: follows a file like `tail -F`, coping with truncation and rotation."""
from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from pathlib import Path


class FileTailer:
    def __init__(self, path: str, poll_interval: float = 0.5, from_beginning: bool = False):
        self.path = Path(path)
        self._poll_interval = poll_interval
        self._from_beginning = from_beginning
        self._fh = None
        self._inode: object | None = None

    async def lines(self) -> AsyncIterator[str]:
        """Yield lines as they're appended. Runs until the enclosing task is cancelled."""
        await self._open()
        try:
            while True:
                pos = self._fh.tell()
                line = self._fh.readline()
                if line:
                    if line.endswith("\n"):
                        yield line
                    else:
                        # partial line at current EOF -- rewind to before it and wait for the rest
                        self._fh.seek(pos)
                        await self._idle()
                    continue
                await self._idle()
        finally:
            if self._fh:
                self._fh.close()

    async def _idle(self) -> None:
        if not await self._check_rotated():
            await asyncio.sleep(self._poll_interval)

    async def _open(self) -> None:
        while not self.path.exists():
            await asyncio.sleep(self._poll_interval)
        self._fh = open(self.path, "r", encoding="utf-8", errors="replace", newline="")
        self._inode = os.fstat(self._fh.fileno()).st_ino
        if not self._from_beginning:
            self._fh.seek(0, os.SEEK_END)

    async def _check_rotated(self) -> bool:
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            return False

        cur_pos = self._fh.tell()
        same_inode = st.st_ino == self._inode

        if same_inode and st.st_size < cur_pos:
            # truncated in place (e.g. logrotate copytruncate)
            self._fh.seek(0)
            return True

        if not same_inode:
            # replaced (rename+recreate rotation) -- switch over to the new file
            self._fh.close()
            self._fh = open(self.path, "r", encoding="utf-8", errors="replace", newline="")
            self._inode = os.fstat(self._fh.fileno()).st_ino
            return True

        return False

    def close(self) -> None:
        if self._fh:
            self._fh.close()
            self._fh = None
