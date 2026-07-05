"""MCP server exposing query tools over the log template store (stdio transport)."""
from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from .config import AppConfig
from .store import Store


def build_server(config: AppConfig) -> FastMCP:
    store = Store(config.db_path, config.sampling).connect()
    mcp = FastMCP(
        name="log-ai-optimizer",
        instructions=(
            "Query mined log templates instead of raw log lines to save tokens. "
            "Start with list_sources, then get_template_stats or get_anomalies for a source, "
            "and drill_down on a specific template_id for sample raw params."
        ),
    )

    @mcp.tool()
    def list_sources() -> list[dict]:
        """List tailed log sources with their template and total line counts."""
        return store.list_sources()

    @mcp.tool()
    def get_template_stats(source_id: int, since: str | None = None) -> list[dict]:
        """Templates for a source, sorted by count desc. `since` is an ISO-8601 timestamp filtering on last_seen."""
        return store.get_template_stats(source_id, since)

    @mcp.tool()
    def get_anomalies(source_id: int, window_minutes: float = 15.0) -> dict:
        """Templates that are new or spiking (>=3x, >=5 occurrences) in the current window vs. the prior one."""
        return store.get_anomalies(source_id, window_minutes)

    @mcp.tool()
    def drill_down(template_id: int, limit: int = 20) -> dict | None:
        """Sample raw occurrences/params for a specific template_id (most recent first)."""
        return store.drill_down(template_id, limit)

    @mcp.tool()
    def search_templates(query: str, source_id: int | None = None) -> list[dict]:
        """Substring/keyword search over mined templates, optionally scoped to one source."""
        return store.search_templates(query, source_id)

    return mcp
