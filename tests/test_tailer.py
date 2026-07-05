import asyncio
from pathlib import Path

import pytest

from log_ai_optimizer.tailer import FileTailer


async def _collect(tailer: FileTailer, count: int, timeout: float = 5.0) -> list[str]:
    lines: list[str] = []
    gen = tailer.lines()
    try:
        while len(lines) < count:
            line = await asyncio.wait_for(gen.__anext__(), timeout=timeout)
            lines.append(line)
    finally:
        await gen.aclose()
    return lines


@pytest.mark.asyncio
async def test_follows_appended_lines(tmp_path: Path):
    path = tmp_path / "app.log"
    path.write_text("line1\n", encoding="utf-8", newline="")

    tailer = FileTailer(str(path), poll_interval=0.05, from_beginning=True)
    task = asyncio.create_task(_collect(tailer, 2))
    await asyncio.sleep(0.1)
    with path.open("a", encoding="utf-8", newline="") as f:
        f.write("line2\n")

    lines = await task
    assert lines == ["line1\n", "line2\n"]


@pytest.mark.asyncio
async def test_from_beginning_false_skips_existing_content(tmp_path: Path):
    path = tmp_path / "app.log"
    path.write_text("old1\nold2\n", encoding="utf-8", newline="")

    tailer = FileTailer(str(path), poll_interval=0.05, from_beginning=False)
    task = asyncio.create_task(_collect(tailer, 1))
    await asyncio.sleep(0.1)
    with path.open("a", encoding="utf-8", newline="") as f:
        f.write("new1\n")

    lines = await task
    assert lines == ["new1\n"]


@pytest.mark.asyncio
async def test_handles_truncation(tmp_path: Path):
    path = tmp_path / "app.log"
    path.write_text("aaaaaa\n", encoding="utf-8", newline="")

    tailer = FileTailer(str(path), poll_interval=0.05, from_beginning=True)
    task = asyncio.create_task(_collect(tailer, 2))
    await asyncio.sleep(0.1)
    # simulate copytruncate rotation: file shrinks in place to less than our read position
    with path.open("w", encoding="utf-8", newline="") as f:
        f.write("b\n")

    lines = await task
    assert lines == ["aaaaaa\n", "b\n"]
