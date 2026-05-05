from pipeline.consumer import _reconcile_stale_pending


class _LoggerStub:
    def __init__(self):
        self.bound = []
        self.warnings = []

    def bind(self, **kwargs):
        self.bound.append(kwargs)
        return self

    def warning(self, msg):
        self.warnings.append(msg)


def test_reconcile_promotes_pending_to_soft_orphan(monkeypatch):
    updates = []

    class MongoStub:
        @staticmethod
        def find_reprocess_candidates(**kwargs):
            return [
                {
                    "_id": "507f1f77bcf86cd799439011",
                    "payload": {"fullname": "Ana Garcia", "address": "Calle 1"},
                }
            ]

        @staticmethod
        def update_processing(mongo_id, **kwargs):
            updates.append((mongo_id, kwargs))

    lg = _LoggerStub()
    monkeypatch.setattr("pipeline.consumer.logger", lg)
    moved = _reconcile_stale_pending(MongoStub(), stale_seconds=60)
    assert moved == 1
    assert updates[0][1]["processing_status"] == "orphan"
    assert updates[0][1]["orphan_type"] == "soft_orphan"
    assert updates[0][1]["orphan_reason"] == "ttl_expired_without_passport"
    assert any(b.get("type") == "orphan" for b in lg.bound)


def test_reconcile_promotes_no_identity_to_hard_orphan(monkeypatch):
    updates = []

    class MongoStub:
        @staticmethod
        def find_reprocess_candidates(**kwargs):
            return [{"_id": "507f1f77bcf86cd799439012", "payload": {"company": "ACME"}}]

        @staticmethod
        def update_processing(mongo_id, **kwargs):
            updates.append((mongo_id, kwargs))

    lg = _LoggerStub()
    monkeypatch.setattr("pipeline.consumer.logger", lg)
    moved = _reconcile_stale_pending(MongoStub(), stale_seconds=60)
    assert moved == 1
    assert updates[0][1]["orphan_type"] == "hard_orphan"
    assert updates[0][1]["orphan_reason"] == "no_anchor_key"
