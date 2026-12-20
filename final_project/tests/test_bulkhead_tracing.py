import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

import jobs.moderation_worker as worker
import services.moderation as moderation
import settings
from main import app
from observability.tracing import JsonFormatter, trace_id

PREDICT = {
    "seller_id": 1, "is_verified_seller": False, "item_id": 1,
    "name": "Товар", "description": "Описание", "category": 1, "images_qty": 0,
}


def test_bulkhead_rejects_and_releases_capacity(monkeypatch):
    monkeypatch.setattr(settings, "MODEL_MAX_CONCURRENCY", 1)
    monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    before = REGISTRY.get_sample_value("model_rejected_total") or 0
    in_flight = REGISTRY.get_sample_value("model_in_flight") or 0

    async def run():
        started, release = asyncio.Event(), asyncio.Event()

        async def model(*_args):
            started.set()
            await release.wait()
            return True

        monkeypatch.setattr(moderation, "assess_prediction", model)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            first = asyncio.create_task(client.post("/predict", json=PREDICT))
            await started.wait()
            try:
                second = await client.post("/predict", json=PREDICT)
                assert second.status_code == 503
                assert second.headers["Retry-After"] == "1"
                assert REGISTRY.get_sample_value("model_in_flight") == in_flight + 1
            finally:
                release.set()
                await first
            assert (await client.post("/predict", json=PREDICT)).status_code == 200

    asyncio.run(run())
    assert REGISTRY.get_sample_value("model_in_flight") == in_flight
    assert (REGISTRY.get_sample_value("model_rejected_total") or 0) - before == 1


def test_request_id_is_returned_and_context_is_reset(monkeypatch):
    seen = []

    async def model(*_args, **_kwargs):
        seen.append(trace_id.get())
        return True

    import routers.users as users
    monkeypatch.setattr(users, "assess_sync_prediction", model)
    client = TestClient(app)
    response = client.post("/predict", json=PREDICT, headers={"X-Request-ID": "test-trace"})
    assert response.headers["X-Request-ID"] == "test-trace"
    generated = client.post("/predict", json=PREDICT).headers["X-Request-ID"]
    assert generated and generated != "test-trace"
    assert seen == ["test-trace", generated]
    assert trace_id.get() == "-"


def test_worker_uses_kafka_trace_header(monkeypatch):
    seen = []

    async def process(*_args):
        seen.append(trace_id.get())

    monkeypatch.setattr(worker, "_process_message", process)
    message = SimpleNamespace(headers=[("trace_id", b"test-trace")])
    asyncio.run(worker.process_message(None, None, message))
    assert seen == ["test-trace"]
    assert trace_id.get() == "-"


def test_json_log_contains_trace_id():
    token = trace_id.set("test-trace")
    try:
        record = logging.LogRecord("test", logging.INFO, "", 0, "message", (), None)
        assert json.loads(JsonFormatter().format(record))["trace_id"] == "test-trace"
    finally:
        trace_id.reset(token)
