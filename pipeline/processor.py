# pipeline/processor.py
"""
Prometheus metrics HTTP server and counters for the HR pipeline (observability only).

The main processing logic lives in ``pipeline.consumer`` and ``pipeline.redis_accumulator``;
this module intentionally stays small so metrics can be imported without heavy side effects.
"""

import time

from loguru import logger
from prometheus_client import Counter, start_http_server

MESSAGES_PROCESSED = Counter(
    "messages_processed_total",
    "Total number of messages processed by the pipeline",
)
IDENTITY_RESOLUTION_SUCCESS = Counter(
    "identity_resolution_success_total",
    "Successful identity resolutions",
)
RECONCILIATION_RUNS_TOTAL = Counter(
    "reconciliation_runs_total",
    "Number of reconciliation runs executed",
)
RECONCILIATION_STALE_PENDING_PROMOTED_TOTAL = Counter(
    "reconciliation_stale_pending_promoted_total",
    "Pending Mongo rows promoted to orphan by reconciliation",
)
RECONCILIATION_CROSS_STORE_REPAIRED_TOTAL = Counter(
    "reconciliation_cross_store_repaired_total",
    "Mongo statuses repaired to matched from PostgreSQL source_ids",
)
REPROCESS_BATCHES_TOTAL = Counter(
    "reprocess_batches_total",
    "Reprocessing batches executed from manual actions",
)


def start_metrics_server(port: int = 8001) -> None:
    """Exposes Prometheus metrics (must match monitoring/prometheus.yml scrape target)."""
    try:
        start_http_server(port)
        logger.info(
            "Prometheus metrics HTTP server listening on 0.0.0.0:{} (path /metrics)",
            port,
        )
    except OSError as e:
        logger.error("Prometheus metrics server failed to bind port {}: {}", port, e)


def run_processor() -> None:
    """Standalone metrics exporter loop (optional local dev)."""
    start_metrics_server()
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    # Metrics-only dev server. Full stack: uv run python -m pipeline.main
    run_processor()
