"""One Drain3 TemplateMiner per source, with on-disk state so restarts don't re-learn."""
from __future__ import annotations

import dataclasses
import datetime
from pathlib import Path

from drain3 import TemplateMiner
from drain3.file_persistence import FilePersistence
from drain3.template_miner_config import TemplateMinerConfig


@dataclasses.dataclass
class MinedLine:
    source_id: int
    drain_cluster_id: int
    template: str
    params: list[str]
    ts: str
    raw: str


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SourceMiner:
    """Wraps a Drain3 TemplateMiner for a single log source."""

    def __init__(self, source_id: int, state_dir: Path, config: TemplateMinerConfig | None = None):
        state_dir.mkdir(parents=True, exist_ok=True)
        persistence = FilePersistence(str(state_dir / f"source_{source_id}.drain3.bin"))
        self._miner = TemplateMiner(persistence, config=config or TemplateMinerConfig())
        self.source_id = source_id

    def mine(self, line: str) -> MinedLine | None:
        line = line.rstrip("\r\n")
        if not line:
            return None

        result = self._miner.add_log_message(line)
        template: str = result["template_mined"]
        cluster_id: int = result["cluster_id"]

        extracted = self._miner.extract_parameters(template, line)
        params = [p.value for p in extracted] if extracted else []

        return MinedLine(
            source_id=self.source_id,
            drain_cluster_id=cluster_id,
            template=template,
            params=params,
            ts=_now_iso(),
            raw=line,
        )
