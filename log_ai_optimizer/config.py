"""Single-YAML config: log sources, DB path, sampling caps."""
from __future__ import annotations

import dataclasses
from pathlib import Path

import yaml


@dataclasses.dataclass
class SamplingConfig:
    sample_params_cap: int = 5
    occurrences_enabled: bool = True
    occurrences_cap_per_template: int = 200


@dataclasses.dataclass
class AppConfig:
    sources: list[str]
    db_path: str = "logs.db"
    drain_state_dir: str = "drain_state"
    poll_interval_seconds: float = 0.5
    flush_interval_seconds: float = 1.0
    flush_batch_size: int = 100
    sampling: SamplingConfig = dataclasses.field(default_factory=SamplingConfig)

    @classmethod
    def load(cls, path: str | Path) -> "AppConfig":
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        sampling_raw = raw.get("sampling") or {}
        return cls(
            sources=list(raw.get("sources") or []),
            db_path=raw.get("db_path", "logs.db"),
            drain_state_dir=raw.get("drain_state_dir", "drain_state"),
            poll_interval_seconds=float(raw.get("poll_interval_seconds", 0.5)),
            flush_interval_seconds=float(raw.get("flush_interval_seconds", 1.0)),
            flush_batch_size=int(raw.get("flush_batch_size", 100)),
            sampling=SamplingConfig(
                sample_params_cap=int(sampling_raw.get("sample_params_cap", 5)),
                occurrences_enabled=bool(sampling_raw.get("occurrences_enabled", True)),
                occurrences_cap_per_template=int(
                    sampling_raw.get("occurrences_cap_per_template", 200)
                ),
            ),
        )
