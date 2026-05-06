# pipeline/main.py
"""
Continuous pipeline CLI (issue #14): optional Prometheus ``/metrics`` + Kafka ingestor loop.

Loads ``.env`` from the repository root, ensures ``logs/`` exists, then starts
``run_ingestor_forever`` from ``pipeline.consumer``.

Run locally::

    uv run python -m pipeline.main

Docker Compose runs the same module via the ``pipeline`` service (``Dockerfile.pipeline``).
Default metrics port is **8001** to avoid clashing with Django on 8000; override with ``METRICS_PORT`` or ``--metrics-port``.
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from pathlib import Path

from dotenv import load_dotenv
from loguru import logger

_REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_env() -> None:
    load_dotenv(_REPO_ROOT / ".env")


def _ensure_logs_dir() -> None:
    (_REPO_ROOT / "logs").mkdir(parents=True, exist_ok=True)


def _start_metrics_daemon(port: int) -> threading.Thread | None:
    from pipeline.processor import start_metrics_server

    def _run() -> None:
        start_metrics_server(port)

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
        default=int(os.getenv("METRICS_PORT", "8001")),
        help="Prometheus /metrics HTTP port (default 8001 or METRICS_PORT).",
    )
    parser.add_argument(
        "--no-metrics",
        action="store_true",
        help="Do not start the Prometheus metrics HTTP server.",
    )
    ns = parser.parse_args(argv)

    # Import consumer first so Loguru sinks (pipeline.json / orphans.json) are configured
    # before metrics thread logs bind success (see pipeline.consumer module scope).
    from pipeline.consumer import run_ingestor_forever

    if not ns.no_metrics:
        logger.info(
            "Scheduling Prometheus metrics HTTP server on port {} (GET /metrics)...",
            ns.metrics_port,
        )
        _start_metrics_daemon(ns.metrics_port)

    run_ingestor_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
