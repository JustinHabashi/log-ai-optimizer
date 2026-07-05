"""Wires tailer -> miner -> store: one tailer+miner task per source, one batching writer task."""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path

from .config import AppConfig
from .miner import MinedLine, SourceMiner
from .store import Store
from .tailer import FileTailer

logger = logging.getLogger(__name__)


class IngestPipeline:
    def __init__(self, config: AppConfig):
        self._config = config
        self.store = Store(config.db_path, config.sampling)
        self._queue: asyncio.Queue[MinedLine] = asyncio.Queue()

    async def run(self) -> None:
        self.store.connect()
        state_dir = Path(self._config.drain_state_dir)

        tasks = []
        for path in self._config.sources:
            source_id = self.store.get_or_create_source(path)
            miner = SourceMiner(source_id, state_dir)
            tasks.append(asyncio.create_task(self._tail_source(path, miner), name=f"tail:{path}"))
        tasks.append(asyncio.create_task(self._flush_loop(), name="flush"))

        logger.info("ingest pipeline started for %d source(s) -> %s", len(self._config.sources), self._config.db_path)
        try:
            await asyncio.gather(*tasks)
        finally:
            self.store.close()

    async def _tail_source(self, path: str, miner: SourceMiner) -> None:
        tailer = FileTailer(path, poll_interval=self._config.poll_interval_seconds)
        async for line in tailer.lines():
            mined = miner.mine(line)
            if mined:
                await self._queue.put(mined)

    async def _flush_loop(self) -> None:
        batch: list[MinedLine] = []
        while True:
            try:
                item = await asyncio.wait_for(
                    self._queue.get(), timeout=self._config.flush_interval_seconds
                )
                batch.append(item)
                while len(batch) < self._config.flush_batch_size:
                    try:
                        batch.append(self._queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
            except asyncio.TimeoutError:
                pass

            if batch:
                self.store.apply_batch(batch)
                logger.debug("flushed %d mined line(s)", len(batch))
                batch = []
