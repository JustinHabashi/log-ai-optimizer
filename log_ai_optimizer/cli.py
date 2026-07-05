from __future__ import annotations

import argparse
import asyncio
import logging

from .config import AppConfig
from .pipeline import IngestPipeline
from .server import build_server


def main() -> None:
    parser = argparse.ArgumentParser(prog="log-ai-optimizer")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest_p = sub.add_parser("ingest", help="Tail configured log files, mine templates, write to the SQLite store")
    ingest_p.add_argument("config", help="Path to YAML config file")

    serve_p = sub.add_parser("serve", help="Run the MCP query server (stdio transport)")
    serve_p.add_argument("config", help="Path to YAML config file")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    config = AppConfig.load(args.config)

    if args.command == "ingest":
        asyncio.run(IngestPipeline(config).run())
    elif args.command == "serve":
        build_server(config).run()


if __name__ == "__main__":
    main()
