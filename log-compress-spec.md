# Log Compression & AI Query Service — Spec

## Purpose
Cut token cost of AI log monitoring. Compress logs into templates + stats, expose query interface (MCP) so AI pulls only what it needs.

## Architecture (prototype)
```
log file(s) → tailer (asyncio task per file)
            → Drain3 miner (one per source)
            → SQLite store
            → MCP server (query tools for Claude)
```

## Stack
- Python 3.11+, asyncio
- drain3 (template mining)
- SQLite
- MCP server: python `mcp` SDK (stdio transport for prototype)

## Schema
```sql
sources(id INTEGER PK, path TEXT UNIQUE, created_at TEXT)

templates(
  id INTEGER PK,
  source_id INTEGER REFERENCES sources(id),
  drain_cluster_id INTEGER,
  template TEXT,
  first_seen TEXT,
  last_seen TEXT,
  count INTEGER DEFAULT 0,
  sample_params TEXT  -- JSON, last N param sets
)

-- optional occurrence sampling (cap rows per template)
occurrences(
  id INTEGER PK,
  template_id INTEGER REFERENCES templates(id),
  ts TEXT,
  params TEXT  -- JSON
)
```

## Components

### 1. Tailer
- asyncio task per configured file
- follow mode (like `tail -F`), handle rotation
- feeds raw lines + source_id to miner

### 2. Miner
- one Drain3 `TemplateMiner` instance per source
- on each line: mine → upsert template row (count++, last_seen, rotate sample_params)
- persist Drain3 state (file snapshot) so restarts don't re-learn

### 3. Store
- SQLite, WAL mode
- batch writes (flush every ~1s or 100 lines)

### 4. MCP server
Tools:
- `list_sources()` → sources + template counts
- `get_template_stats(source_id, since?)` → templates w/ counts, sorted by count
- `get_anomalies(source_id, window)` → templates new or spiking vs prior window
- `drill_down(template_id, limit)` → sample occurrences/params
- `search_templates(query)` → substring/keyword match

## Config
Single YAML: list of file paths, DB path, sampling caps.

## Phases
1. Tailer + Drain3 on one file, print templates (validate mining quality)
2. SQLite store + multi-file
3. MCP server + tools
4. Anomaly detection (window comparison)

## Non-goals (prototype)
Auth, retention policies, dashboards.

## Future / enterprise path (deferred)
- SQLite → Postgres (concurrent writers, retention)
- Direct tailing → push ingestion (OTLP / syslog / Fluent Bit)
- Queue between ingest & store (Redis/Kafka) for burst tolerance
- Stateless MCP server, horizontal scale, shared DB
- AuthN on MCP endpoint, per-team source scoping
- `source_id` in schema from day 1 keeps this path open (done)
