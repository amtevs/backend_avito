import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import clients.redis as redis_client
import main
import repositories.predictions as predictions
import services.moderation as moderation
import settings
from errors import DatabaseBusyError
from repositories.items import ItemRepository
from repositories.predictions import PredictionRepository


def sample(name: str, labels: dict | None = None) -> float:
    return REGISTRY.get_sample_value(name, labels or {}) or 0.0


def test_middleware_counts_route_templates_and_errors(monkeypatch):
    monkeypatch.setattr(redis_client, "_redis_client", object())
    monkeypatch.setattr(main.app.state, "db_pool", object(), raising=False)
    result = AsyncMock(return_value={
        "task_id": 1, "status": "pending", "is_violation": None, "error_message": None,
    })
    monkeypatch.setattr(PredictionRepository, "get_task_result", result)
    route = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "200"}
    unmatched = {"method": "GET", "path": "unmatched", "status": "404"}
    failed = {"method": "GET", "path": "/moderation_result/{task_id}", "status": "500"}
    before = [sample("http_requests_total", labels) for labels in (route, unmatched, failed)]
    in_flight = sample("http_in_flight_requests")

    client = TestClient(main.app, raise_server_exceptions=False)
    assert client.get("/moderation_result/1").status_code == 200
    assert client.get("/moderation_result/2").status_code == 200
    assert client.get("/unknown").status_code == 404
    result.side_effect = RuntimeError("handler failed")
    response = client.get("/moderation_result/3", headers={"X-Request-ID": "failed-request"})
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "failed-request"

    after = [sample("http_requests_total", labels) for labels in (route, unmatched, failed)]
    assert [a - b for a, b in zip(after, before)] == [2, 1, 1]
    assert sample("http_in_flight_requests") == in_flight


def test_model_timeout_returns_503(monkeypatch):
    async def slow_model():
        await asyncio.sleep(0.05)

    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.001)
    monkeypatch.setattr(moderation, "wait_for_model", slow_model)
    labels = {"result": "timeout"}
    before = sample("model_predictions_total", labels)
    response = TestClient(main.app).post("/predict", json={
        "seller_id": 1, "is_verified_seller": True, "item_id": 1,
        "name": "Товар", "description": "Описание", "category": 1, "images_qty": 0,
    })
    assert response.status_code == 503
    assert sample("model_predictions_total", labels) - before == 1


def test_redis_error_falls_back_to_postgres(monkeypatch):
    client = SimpleNamespace(get=AsyncMock(side_effect=ConnectionError("Redis unavailable")),
                             set=AsyncMock())
    monkeypatch.setattr(redis_client, "_redis_client", client)
    monkeypatch.setattr(main.app.state, "db_pool", object(), raising=False)

    @asynccontextmanager
    async def connection(_pool):
        yield object()

    monkeypatch.setattr(predictions, "acquire_pool_connection", connection)
    monkeypatch.setattr(ItemRepository, "get_for_prediction", AsyncMock(return_value={
        "is_verified_seller": False, "images_qty": 0,
    }))
    labels = {"result": "error"}
    before = sample("cache_requests_total", labels)
    response = TestClient(main.app).get("/simple_predict", params={"item_id": 1})
    assert response.status_code == 200
    assert response.json() is True
    assert sample("cache_requests_total", labels) - before == 1


@pytest.mark.parametrize(("db_ok", "redis_ok", "status_code", "status"), [
    (True, True, 200, "ok"),
    (False, True, 503, "unavailable"),
    (True, False, 200, "degraded"),
])
def test_health_checks(monkeypatch, db_ok, redis_ok, status_code, status):
    monkeypatch.setattr(main.app.state, "db_pool", object(), raising=False)

    @asynccontextmanager
    async def connection(_pool):
        if not db_ok:
            raise DatabaseBusyError("PostgreSQL unavailable")
        yield SimpleNamespace(fetchval=AsyncMock(return_value=1))

    redis = SimpleNamespace(ping=AsyncMock(
        side_effect=None if redis_ok else ConnectionError("Redis unavailable")
    ))
    monkeypatch.setattr(main, "acquire_pool_connection", connection)
    monkeypatch.setattr(main, "get_redis_client", lambda: redis)
    client = TestClient(main.app)
    assert client.get("/health/live").status_code == 200
    response = client.get("/health/ready")
    assert response.status_code == status_code
    assert response.json()["status"] == status
    assert response.json()["dependencies"] == {
        "postgres": "ok" if db_ok else "unavailable",
        "redis": "ok" if redis_ok else "unavailable",
    }
