from pathlib import Path

from log_ai_optimizer.config import SamplingConfig
from log_ai_optimizer.miner import MinedLine
from log_ai_optimizer.store import Store


def make_store(tmp_path: Path, **sampling_overrides) -> Store:
    sampling = SamplingConfig(**sampling_overrides)
    return Store(str(tmp_path / "test.db"), sampling).connect()


def test_get_or_create_source_is_idempotent(tmp_path: Path):
    store = make_store(tmp_path)
    a = store.get_or_create_source("/var/log/app.log")
    b = store.get_or_create_source("/var/log/app.log")
    c = store.get_or_create_source("/var/log/other.log")
    assert a == b
    assert a != c


def test_apply_batch_upserts_and_counts(tmp_path: Path):
    store = make_store(tmp_path, sample_params_cap=2)
    source_id = store.get_or_create_source("/var/log/app.log")

    events = [
        MinedLine(source_id, 1, "user <*> logged in", ["1"], "2026-01-01T00:00:00.000000Z", "user 1 logged in"),
        MinedLine(source_id, 1, "user <*> logged in", ["2"], "2026-01-01T00:00:01.000000Z", "user 2 logged in"),
        MinedLine(source_id, 1, "user <*> logged in", ["3"], "2026-01-01T00:00:02.000000Z", "user 3 logged in"),
    ]
    store.apply_batch(events)

    stats = store.get_template_stats(source_id)
    assert len(stats) == 1
    assert stats[0]["count"] == 3
    # only the last `sample_params_cap` param sets are retained
    assert stats[0]["sample_params"] == [["2"], ["3"]]
    assert stats[0]["last_seen"] == "2026-01-01T00:00:02.000000Z"


def test_apply_batch_separates_distinct_templates(tmp_path: Path):
    store = make_store(tmp_path)
    source_id = store.get_or_create_source("/var/log/app.log")

    events = [
        MinedLine(source_id, 1, "user <*> logged in", ["1"], "t0", "raw a"),
        MinedLine(source_id, 2, "disk usage at <*>%", ["90"], "t1", "raw b"),
    ]
    store.apply_batch(events)

    stats = store.get_template_stats(source_id)
    assert len(stats) == 2
    assert {s["drain_cluster_id"] for s in stats} == {1, 2}


def test_occurrences_capped_per_template(tmp_path: Path):
    store = make_store(tmp_path, occurrences_cap_per_template=3)
    source_id = store.get_or_create_source("/var/log/app.log")

    events = [
        MinedLine(source_id, 1, "tick <*>", [str(i)], f"t{i}", f"tick {i}") for i in range(10)
    ]
    store.apply_batch(events)

    template_id = store.get_template_stats(source_id)[0]["template_id"]
    detail = store.drill_down(template_id, limit=100)
    assert len(detail["occurrences"]) == 3
    # newest occurrences are kept
    assert detail["occurrences"][0]["ts"] == "t9"


def test_search_templates_substring_match(tmp_path: Path):
    store = make_store(tmp_path)
    source_id = store.get_or_create_source("/var/log/app.log")
    store.apply_batch(
        [
            MinedLine(source_id, 1, "connection timeout after <*>s", [], "t0", "raw"),
            MinedLine(source_id, 2, "user logged in", [], "t1", "raw"),
        ]
    )

    results = store.search_templates("timeout")
    assert len(results) == 1
    assert "timeout" in results[0]["template"]


def test_list_sources_reports_template_and_line_counts(tmp_path: Path):
    store = make_store(tmp_path)
    source_id = store.get_or_create_source("/var/log/app.log")
    store.apply_batch(
        [
            MinedLine(source_id, 1, "a", [], "t0", "raw"),
            MinedLine(source_id, 1, "a", [], "t1", "raw"),
            MinedLine(source_id, 2, "b", [], "t2", "raw"),
        ]
    )

    sources = store.list_sources()
    assert len(sources) == 1
    assert sources[0]["template_count"] == 2
    assert sources[0]["line_count"] == 3


def test_get_anomalies_flags_new_template_in_current_window(tmp_path: Path):
    import datetime

    store = make_store(tmp_path)
    source_id = store.get_or_create_source("/var/log/app.log")
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()

    store.apply_batch([MinedLine(source_id, 1, "brand new error <*>", ["x"], now, "raw")] * 6)

    result = store.get_anomalies(source_id, window_minutes=15)
    assert any(t["template_id"] == store.get_template_stats(source_id)[0]["template_id"] for t in result["new_templates"])
