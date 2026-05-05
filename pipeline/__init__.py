"""
Streaming ingestion package: Kafka consumer, Mongo raw store, Redis staging, PostgreSQL batch UPSERT.

Entry points:
    - ``python -m pipeline.main`` — metrics HTTP + consumer loop (recommended).
    - ``pipeline.consumer.run_ingestor_forever`` — consumer only (used by main).

See ``docs/DEVELOPER_HANDOVER.md`` for architecture context.
"""
