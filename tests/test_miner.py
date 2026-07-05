from pathlib import Path

from log_ai_optimizer.miner import SourceMiner


def test_mines_common_template_and_extracts_params(tmp_path: Path):
    miner = SourceMiner(source_id=1, state_dir=tmp_path)

    # the first line of a new cluster has no generalization yet -- its own template
    # is the literal line. Only once a second, similar line arrives does drain3
    # generalize the cluster's template to use wildcards.
    a = miner.mine("user 42 logged in from 10.0.0.1")
    b = miner.mine("user 99 logged in from 10.0.0.9")

    assert a is not None and b is not None
    assert a.drain_cluster_id == b.drain_cluster_id
    assert b.template == "user <*> logged in from <*>"
    assert b.params == ["99", "10.0.0.9"]


def test_blank_line_returns_none(tmp_path: Path):
    miner = SourceMiner(source_id=1, state_dir=tmp_path)
    assert miner.mine("\n") is None
    assert miner.mine("") is None


def test_state_persists_across_instances(tmp_path: Path):
    miner = SourceMiner(source_id=7, state_dir=tmp_path)
    first = miner.mine("connection established to 10.0.0.1:8080")
    assert first is not None

    reloaded = SourceMiner(source_id=7, state_dir=tmp_path)
    second = reloaded.mine("connection established to 10.0.0.2:9090")
    assert second is not None
    assert second.drain_cluster_id == first.drain_cluster_id
