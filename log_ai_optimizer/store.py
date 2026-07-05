"""SQLite-backed store: sources/templates/occurrences, WAL mode, batched writes."""
from __future__ import annotations

import datetime
import json
import sqlite3
from collections import defaultdict
from pathlib import Path

from .config import SamplingConfig
from .miner import MinedLine

SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
    id INTEGER PRIMARY KEY,
    path TEXT UNIQUE,
    created_at TEXT
);

CREATE TABLE IF NOT EXISTS templates (
    id INTEGER PRIMARY KEY,
    source_id INTEGER REFERENCES sources(id),
    drain_cluster_id INTEGER,
    template TEXT,
    first_seen TEXT,
    last_seen TEXT,
    count INTEGER DEFAULT 0,
    sample_params TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_templates_source_cluster
    ON templates(source_id, drain_cluster_id);

CREATE TABLE IF NOT EXISTS occurrences (
    id INTEGER PRIMARY KEY,
    template_id INTEGER REFERENCES templates(id),
    ts TEXT,
    params TEXT
);
CREATE INDEX IF NOT EXISTS idx_occurrences_template_id ON occurrences(template_id);
CREATE INDEX IF NOT EXISTS idx_occurrences_ts ON occurrences(ts);
"""


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class Store:
    """Owns the SQLite connection. Safe for one writer + multiple readers under WAL."""

    def __init__(self, db_path: str, sampling: SamplingConfig | None = None):
        self._db_path = db_path
        self._sampling = sampling or SamplingConfig()
        self._conn: sqlite3.Connection | None = None

    def connect(self) -> "Store":
        Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(SCHEMA)
        self._conn.commit()
        return self

    def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        assert self._conn is not None, "Store.connect() must be called first"
        return self._conn

    # ---- writer side ---------------------------------------------------

    def get_or_create_source(self, path: str) -> int:
        cur = self.conn.execute("SELECT id FROM sources WHERE path = ?", (path,))
        row = cur.fetchone()
        if row:
            return row[0]
        cur = self.conn.execute(
            "INSERT INTO sources(path, created_at) VALUES (?, ?)", (path, _now_iso())
        )
        self.conn.commit()
        return cur.lastrowid

    def apply_batch(self, events: list[MinedLine]) -> None:
        """Upsert template rows (count/last_seen/sample_params) and, optionally, sampled occurrences."""
        if not events:
            return

        groups: dict[tuple[int, int], list[MinedLine]] = defaultdict(list)
        for event in events:
            groups[(event.source_id, event.drain_cluster_id)].append(event)

        conn = self.conn
        with conn:
            for (source_id, cluster_id), group in groups.items():
                template_id = self._upsert_template(conn, source_id, cluster_id, group)
                if self._sampling.occurrences_enabled:
                    self._insert_occurrences(conn, template_id, group)

    def _upsert_template(
        self,
        conn: sqlite3.Connection,
        source_id: int,
        cluster_id: int,
        group: list[MinedLine],
    ) -> int:
        row = conn.execute(
            "SELECT id, sample_params FROM templates WHERE source_id = ? AND drain_cluster_id = ?",
            (source_id, cluster_id),
        ).fetchone()

        template_text = group[-1].template
        last_ts = group[-1].ts
        new_params = [g.params for g in group if g.params]
        cap = self._sampling.sample_params_cap

        if row is None:
            sample = new_params[-cap:] if cap > 0 else []
            cur = conn.execute(
                """INSERT INTO templates
                   (source_id, drain_cluster_id, template, first_seen, last_seen, count, sample_params)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (source_id, cluster_id, template_text, group[0].ts, last_ts, len(group), json.dumps(sample)),
            )
            return cur.lastrowid

        template_id, sample_json = row
        existing = json.loads(sample_json) if sample_json else []
        merged = (existing + new_params)[-cap:] if cap > 0 else []
        conn.execute(
            """UPDATE templates
               SET template = ?, last_seen = ?, count = count + ?, sample_params = ?
               WHERE id = ?""",
            (template_text, last_ts, len(group), json.dumps(merged), template_id),
        )
        return template_id

    def _insert_occurrences(
        self, conn: sqlite3.Connection, template_id: int, group: list[MinedLine]
    ) -> None:
        conn.executemany(
            "INSERT INTO occurrences(template_id, ts, params) VALUES (?, ?, ?)",
            [(template_id, e.ts, json.dumps(e.params)) for e in group],
        )
        cap = self._sampling.occurrences_cap_per_template
        conn.execute(
            """DELETE FROM occurrences
               WHERE template_id = ?
                 AND id NOT IN (
                     SELECT id FROM occurrences
                     WHERE template_id = ?
                     ORDER BY id DESC LIMIT ?
                 )""",
            (template_id, template_id, cap),
        )

    # ---- reader side (used by the MCP server) --------------------------

    def list_sources(self) -> list[dict]:
        rows = self.conn.execute(
            """SELECT s.id, s.path, s.created_at,
                      COUNT(t.id) AS template_count,
                      COALESCE(SUM(t.count), 0) AS line_count
               FROM sources s
               LEFT JOIN templates t ON t.source_id = s.id
               GROUP BY s.id
               ORDER BY s.id"""
        ).fetchall()
        return [
            {
                "source_id": r[0],
                "path": r[1],
                "created_at": r[2],
                "template_count": r[3],
                "line_count": r[4],
            }
            for r in rows
        ]

    def get_template_stats(self, source_id: int, since: str | None = None) -> list[dict]:
        query = (
            "SELECT id, drain_cluster_id, template, first_seen, last_seen, count, sample_params "
            "FROM templates WHERE source_id = ?"
        )
        params: list = [source_id]
        if since:
            query += " AND last_seen >= ?"
            params.append(since)
        query += " ORDER BY count DESC"
        rows = self.conn.execute(query, params).fetchall()
        return [self._template_row_to_dict(r) for r in rows]

    def search_templates(self, query: str, source_id: int | None = None) -> list[dict]:
        sql = (
            "SELECT id, source_id, drain_cluster_id, template, first_seen, last_seen, count, sample_params "
            "FROM templates WHERE template LIKE ?"
        )
        params: list = [f"%{query}%"]
        if source_id is not None:
            sql += " AND source_id = ?"
            params.append(source_id)
        sql += " ORDER BY count DESC"
        rows = self.conn.execute(sql, params).fetchall()
        return [
            {"source_id": r[1], **self._template_row_to_dict((r[0], r[2], r[3], r[4], r[5], r[6], r[7]))}
            for r in rows
        ]

    def drill_down(self, template_id: int, limit: int = 20) -> dict | None:
        template_row = self.conn.execute(
            "SELECT id, source_id, drain_cluster_id, template, first_seen, last_seen, count, sample_params "
            "FROM templates WHERE id = ?",
            (template_id,),
        ).fetchone()
        if template_row is None:
            return None

        occ_rows = self.conn.execute(
            "SELECT ts, params FROM occurrences WHERE template_id = ? ORDER BY id DESC LIMIT ?",
            (template_id, limit),
        ).fetchall()

        return {
            "template_id": template_row[0],
            "source_id": template_row[1],
            "drain_cluster_id": template_row[2],
            "template": template_row[3],
            "first_seen": template_row[4],
            "last_seen": template_row[5],
            "count": template_row[6],
            "sample_params": json.loads(template_row[7]) if template_row[7] else [],
            "occurrences": [
                {"ts": ts, "params": json.loads(params) if params else []} for ts, params in occ_rows
            ],
        }

    def get_anomalies(self, source_id: int, window_minutes: float) -> dict:
        """Compare occurrence counts in the current window vs. the prior equal-length window.

        Relies on the (possibly capped/sampled) `occurrences` table for per-line timestamps,
        so counts are approximate when a template's occurrence volume exceeds its sampling cap.
        """
        now = datetime.datetime.now(datetime.timezone.utc)
        window = datetime.timedelta(minutes=window_minutes)
        current_start = now - window
        prior_start = now - 2 * window

        templates = self.conn.execute(
            "SELECT id, template, first_seen, count FROM templates WHERE source_id = ?",
            (source_id,),
        ).fetchall()

        new_templates = []
        spiking = []
        for template_id, template_text, first_seen, total_count in templates:
            current_count = self._count_occurrences_between(
                template_id, current_start.isoformat(), now.isoformat()
            )
            prior_count = self._count_occurrences_between(
                template_id, prior_start.isoformat(), current_start.isoformat()
            )

            entry = {
                "template_id": template_id,
                "template": template_text,
                "current_window_count": current_count,
                "prior_window_count": prior_count,
                "total_count": total_count,
            }

            if first_seen >= current_start.isoformat() and prior_count == 0:
                new_templates.append(entry)
            elif prior_count > 0 and current_count >= 5 and current_count >= prior_count * 3:
                entry["ratio"] = current_count / prior_count
                spiking.append(entry)

        spiking.sort(key=lambda e: e["ratio"], reverse=True)
        new_templates.sort(key=lambda e: e["current_window_count"], reverse=True)

        return {
            "source_id": source_id,
            "window_minutes": window_minutes,
            "new_templates": new_templates,
            "spiking_templates": spiking,
        }

    def _count_occurrences_between(self, template_id: int, start_iso: str, end_iso: str) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) FROM occurrences WHERE template_id = ? AND ts >= ? AND ts < ?",
            (template_id, start_iso, end_iso),
        ).fetchone()
        return row[0]

    @staticmethod
    def _template_row_to_dict(row: tuple) -> dict:
        template_id, cluster_id, template, first_seen, last_seen, count, sample_params = row
        return {
            "template_id": template_id,
            "drain_cluster_id": cluster_id,
            "template": template,
            "first_seen": first_seen,
            "last_seen": last_seen,
            "count": count,
            "sample_params": json.loads(sample_params) if sample_params else [],
        }
