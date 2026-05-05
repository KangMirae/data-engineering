# pipeline/main.py
"""
Continuous pipeline CLI (issue #14): optional Prometheus ``/metrics`` + Kafka ingestor loop.

Loads ``.env`` from the repository root, ensures ``logs/`` exists, then starts
``run_ingestor_forever`` from ``pipeline.consumer``.

Run locally::

    uv run python -m pipeline.main

Docker Compose runs the same module via the ``pipeline`` service (``Dockerfile.pipeline``).
Use ``--no-metrics`` or ``--metrics-port`` if port 8000 conflicts with Django dev server.
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from pathlib import Path

from dotenv import load_dotenv

_REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_env() -> None:
    load_dotenv(_REPO_ROOT / ".env")


def _ensure_logs_dir() -> None:
    (_REPO_ROOT / "logs").mkdir(parents=True, exist_ok=True)


def _start_metrics_daemon(port: int) -> threading.Thread | None:
    from pipeline.processor import start_metrics_server

    def _run() -> None:
        try:
            start_metrics_server(port)
        except OSError as e:
            # Port in use or bind error — log and exit thread; ingestor still runs.
            from loguru import logger

            logger.error(f"Metrics server failed to bind port {port}: {e}")

    t = threading.Thread(target=_run, name="hr-pipeline-metrics", daemon=True)
    t.start()
    return t


def main(argv: list[str] | None = None) -> int:
    _load_env()
    _ensure_logs_dir()

    parser = argparse.ArgumentParser(
        description="HR Insights continuous data pipeline (Kafka consumer + stores + metrics).",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=int(os.getenv("METRICS_PORT", "8000")),
        help="Prometheus /metrics HTTP port (default 8000 or METRICS_PORT).",
    )
    parser.add_argument(
        "--no-metrics",
        action="store_true",
        help="Do not start the Prometheus metrics HTTP server.",
    )
    ns = parser.parse_args(argv)

    if not ns.no_metrics:
        _start_metrics_daemon(ns.metrics_port)

    from pipeline.consumer import run_ingestor_forever

    run_ingestor_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
