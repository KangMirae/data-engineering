# pipeline/processor.py
"""
Prometheus metrics HTTP server and counters for the HR pipeline (observability only).

The main processing logic lives in ``pipeline.consumer`` and ``pipeline.redis_accumulator``;
this module intentionally stays small so metrics can be imported without heavy side effects.
"""

import time

from prometheus_client import Counter, start_http_server

MESSAGES_PROCESSED = Counter(
    "messages_processed_total",
    "Total number of messages processed by the pipeline",
)
IDENTITY_RESOLUTION_SUCCESS = Counter(
    "identity_resolution_success_total",
    "Successful identity resolutions",
)


def start_metrics_server(port: int = 8000) -> None:
    """Exposes Prometheus metrics (must match monitoring/prometheus.yml scrape target)."""
    start_http_server(port)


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
