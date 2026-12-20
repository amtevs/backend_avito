from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from main import app
import routers.users as users


@pytest.mark.parametrize("item_id", [0, -1, 2_147_483_648, 1.0, True, "1", None])
def test_async_predict_rejects_invalid_id(item_id):
    response = TestClient(app).post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 400
    assert response.json()["detail"][0]["field"] == "body.item_id"


@pytest.mark.parametrize("path", [
    "/simple_predict?item_id=1.0", "/simple_predict?item_id=2147483648",
    "/simple_predict", "/moderation_result/2147483648", "/close?item_id=0",
])
def test_query_and_path_ids_are_validated(path):
    client = TestClient(app)
    response = client.post(path) if path.startswith("/close") else client.get(path)
    assert response.status_code == 400
    assert response.json()["detail"][0]["field"]


def test_unexpected_business_error_returns_500(monkeypatch):
    monkeypatch.setattr(users, "assess_sync_prediction", AsyncMock(side_effect=RuntimeError("failure")))
    response = TestClient(app, raise_server_exceptions=False).post("/predict", json={
        "seller_id": 1, "is_verified_seller": True, "item_id": 1,
        "name": "Товар", "description": "Описание", "category": 1, "images_qty": 0,
    })
    assert response.status_code == 500
    assert response.json()["detail"] == "Internal Server Error"
