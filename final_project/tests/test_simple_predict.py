import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4
import asyncpg
import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from main import app
import jobs.moderation_worker as moderation_worker
import jobs.outbox_relay as outbox_relay
from repositories.items import ItemRepository
from repositories.outbox import OutboxPostgresStorage
from repositories.users import UserRepository
import services.audit as audit
import services.moderation as moderation_service
import settings

DATABASE_URL = settings.DATABASE_URL


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def create_ad(client):
    created_records = []

    def create(is_verified: bool, images_qty: int) -> tuple[int, int]:
        async def insert():
            connection = await asyncpg.connect(DATABASE_URL)
            try:
                user_id = await UserRepository(connection).create(
                    first_name="Тест",
                    last_name="Пользователь",
                    is_verified=is_verified,
                )
                item_id = await ItemRepository(connection).create(
                    seller_id=user_id,
                    name="Объявление",
                    description="Описание",
                    category=1,
                    images_qty=images_qty,
                )
                return user_id, item_id
            finally:
                await connection.close()

        records = asyncio.run(insert())
        created_records.append(records)
        return records

    yield create

    async def cleanup():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            for user_id, item_id in created_records:
                event_ids = await connection.fetch(
                    "SELECT event_id FROM outbox WHERE key = $1",
                    str(item_id),
                )
                if event_ids:
                    await connection.execute(
                        "DELETE FROM processed_events WHERE event_id = ANY($1::UUID[])",
                        [row["event_id"] for row in event_ids],
                    )
                await connection.execute(
                    "DELETE FROM outbox WHERE key = $1",
                    str(item_id),
                )
                await connection.execute(
                    "DELETE FROM moderation_results WHERE item_id = $1",
                    item_id,
                )
                await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
                await connection.execute("DELETE FROM users WHERE id = $1", user_id)
        finally:
            await connection.close()

    asyncio.run(cleanup())


def db_fetchrow(query: str, *args):
    async def fetch():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            return await connection.fetchrow(query, *args)
        finally:
            await connection.close()

    return asyncio.run(fetch())


def db_fetchval(query: str, *args):
    async def fetch():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            return await connection.fetchval(query, *args)
        finally:
            await connection.close()

    return asyncio.run(fetch())


def load_task_event(item_id: int, task_id: int) -> dict:
    row = db_fetchrow(
        """
        SELECT payload
        FROM outbox
        WHERE key = $1 AND payload->>'task_id' = $2
        """,
        str(item_id),
        str(task_id),
    )
    payload = row["payload"]
    return json.loads(payload) if isinstance(payload, str) else payload


@pytest.mark.parametrize(
    ("is_verified", "images_qty", "expected"),
    [
        (False, 0, True),
        (True, 0, False),
        (False, 1, False),
    ],
)
@pytest.mark.integration
def test_simple_predict_result(
    client,
    create_ad,
    is_verified: bool,
    images_qty: int,
    expected: bool,
) -> None:
    _, item_id = create_ad(is_verified, images_qty)
    response = client.get(
        "/simple_predict",
        params={"item_id": item_id},
    )
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.integration
def test_create_user_and_item(client, create_ad) -> None:
    user_id, item_id = create_ad(is_verified=False, images_qty=2)

    async def get_item():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            return await ItemRepository(connection).get_for_prediction(item_id)
        finally:
            await connection.close()

    item = asyncio.run(get_item())
    assert user_id > 0
    assert item_id > 0
    assert item is not None
    assert item["seller_id"] == user_id
    assert item["images_qty"] == 2


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"item_id": "не число"},
    ],
)
@pytest.mark.integration
def test_simple_predict_validates_item_id(client, params) -> None:
    response = client.get("/simple_predict", params=params)
    assert response.status_code == 400


@pytest.mark.integration
def test_simple_predict_returns_404_for_missing_item(client) -> None:
    response = client.get(
        "/simple_predict",
        params={"item_id": 2_000_000_000},
    )
    assert response.status_code == 404


@pytest.mark.integration
def test_async_predict_creates_task_and_outbox_event(client, create_ad) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=1)
    response = client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 200
    assert response.json()["status"] == "pending"
    task_id = response.json()["task_id"]
    task = db_fetchrow(
        "SELECT status FROM moderation_results WHERE id = $1",
        task_id,
    )
    event_row = db_fetchrow(
        """
        SELECT event_id, topic, key, payload
        FROM outbox
        WHERE topic = $1 AND key = $2 AND payload->>'task_id' = $3
        """,
        "moderation.requests",
        str(item_id),
        str(task_id),
    )
    payload = event_row["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    assert task["status"] == "pending"
    assert event_row["topic"] == "moderation.requests"
    assert event_row["key"] == str(item_id)
    assert payload["event_id"] == str(event_row["event_id"])
    assert payload["task_id"] == task_id
    assert payload["item_id"] == item_id
    assert "created_at" in payload


@pytest.mark.integration
def test_async_predict_returns_404_for_missing_item(client) -> None:
    response = client.post("/async_predict", json={"item_id": 2_000_000_000})
    assert response.status_code == 404


@pytest.mark.parametrize(
    "body",
    [None, {"item_id": "not-an-int"}, {"item_id": 0}],
)
@pytest.mark.integration
def test_async_predict_validation_returns_400(client, body) -> None:
    response = (
        client.post("/async_predict", json=body)
        if body is not None
        else client.post("/async_predict")
    )
    assert response.status_code == 400


@pytest.mark.parametrize(
    ("status", "is_violation", "error_message"),
    [
        ("pending", None, None),
        ("completed", False, None),
        ("failed", None, "ошибка"),
    ],
)
@pytest.mark.integration
def test_moderation_result_returns_each_status(
    client,
    create_ad,
    status: str,
    is_violation: bool | None,
    error_message: str | None,
) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=1)
    task_id = db_fetchval(
        """
        INSERT INTO moderation_results (item_id, status, is_violation, error_message)
        VALUES ($1, $2, $3, $4)
        RETURNING id
        """,
        item_id,
        status,
        is_violation,
        error_message,
    )
    response = client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": status,
        "is_violation": is_violation,
        "error_message": error_message,
    }


@pytest.mark.integration
def test_moderation_result_returns_404_for_missing_task(client) -> None:
    response = client.get("/moderation_result/2000000000")
    assert response.status_code == 404


@pytest.mark.integration
def test_async_predict_rolls_back_task_if_outbox_insert_fails(client, create_ad, monkeypatch) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=1)

    async def fail_insert(*args, **kwargs):
        raise RuntimeError("outbox write failed")

    monkeypatch.setattr(OutboxPostgresStorage, "insert", fail_insert)
    with pytest.raises(RuntimeError, match="outbox write failed"):
        client.post("/async_predict", json={"item_id": item_id})
    count = db_fetchval(
        "SELECT COUNT(*) FROM moderation_results WHERE item_id = $1",
        item_id,
    )
    assert count == 0


def test_outbox_relay_publishes_pending_and_skips_published(monkeypatch) -> None:
    pending_event_id = uuid4()
    published_event_id = uuid4()
    rows = [
        {
            "event_id": pending_event_id,
            "topic": "moderation.requests",
            "key": "42",
            "payload": {"event_id": str(pending_event_id), "task_id": 10},
            "published_at": None,
        },
        {
            "event_id": published_event_id,
            "topic": "moderation.requests",
            "key": "42",
            "payload": {"event_id": str(published_event_id), "task_id": 11},
            "published_at": "already published",
        },
    ]

    class FakeConnection:
        async def fetch(self, query, limit):
            assert "published_at IS NULL" in query
            assert "FOR UPDATE SKIP LOCKED" in query
            return [row for row in rows if row["published_at"] is None][:limit]

        async def execute(self, query, event_ids):
            assert "SET published_at = now()" in query
            self.marked = event_ids

        @asynccontextmanager
        async def transaction(self):
            yield

    connection = FakeConnection()

    @asynccontextmanager
    async def get_connection():
        yield connection

    monkeypatch.setattr(outbox_relay, "get_pg_connection", get_connection)
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    published_count = asyncio.run(outbox_relay.publish_batch(producer))
    assert published_count == 1
    producer.send_and_wait.assert_awaited_once_with(
        "moderation.requests",
        key="42",
        value=rows[0]["payload"],
        headers=[("trace_id", str(pending_event_id).encode())],
    )
    assert connection.marked == [pending_event_id]


@pytest.mark.integration
def test_worker_duplicate_event_predicts_once(client, create_ad, monkeypatch) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=0)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    event = load_task_event(item_id, task_id)
    original_predict = moderation_service.predict_violation
    predict = Mock(wraps=original_predict)
    monkeypatch.setattr(moderation_service, "predict_violation", predict)

    async def process_twice():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            first = await moderation_worker.handle_event(connection, event)
            second = await moderation_worker.handle_event(connection, event)
            return first, second
        finally:
            await connection.close()

    assert asyncio.run(process_twice()) == (True, False)
    assert predict.call_count == 1


@pytest.mark.integration
def test_worker_retries_temporary_error_then_completes(client, create_ad, monkeypatch) -> None:
    before = REGISTRY.get_sample_value("moderation_retries_total") or 0
    _, item_id = create_ad(is_verified=False, images_qty=1)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    event = load_task_event(item_id, task_id)
    predict = Mock(
        side_effect=[
            TimeoutError("model timeout"),
            TimeoutError("model timeout"),
            False,
        ]
    )
    monkeypatch.setattr(moderation_service, "predict_violation", predict)

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr(moderation_worker.asyncio, "sleep", no_sleep)

    async def process():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            return await moderation_worker.handle_with_retry(connection, event)
        finally:
            await connection.close()

    assert asyncio.run(process()) is True
    assert (REGISTRY.get_sample_value("moderation_retries_total") or 0) - before == 2
    assert predict.call_count == 3
    task = db_fetchrow(
        "SELECT status, is_violation FROM moderation_results WHERE id = $1",
        task_id,
    )
    assert task["status"] == "completed"
    assert task["is_violation"] is False


@pytest.mark.integration
def test_worker_permanent_error_goes_to_dlq_without_retry(client, create_ad, monkeypatch) -> None:
    before = REGISTRY.get_sample_value("moderation_dlq_total") or 0
    _, item_id = create_ad(is_verified=False, images_qty=1)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    event = load_task_event(item_id, task_id)
    handle_event = AsyncMock(
        side_effect=moderation_worker.PermanentModerationError("объявление удалено")
    )
    monkeypatch.setattr(moderation_worker, "handle_event", handle_event)
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    message = SimpleNamespace(
        value=json.dumps(event).encode(),
        key=str(item_id).encode(),
        topic="moderation.requests",
        partition=0,
        offset=12,
    )

    async def process():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            await moderation_worker.process_message(connection, producer, message)
        finally:
            await connection.close()

    asyncio.run(process())
    assert (REGISTRY.get_sample_value("moderation_dlq_total") or 0) - before == 1
    handle_event.assert_awaited_once()
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == (settings.MODERATION_DLQ_TOPIC,)
    assert kwargs["key"] == str(item_id)
    assert kwargs["value"]["attempts"] == 1
    assert kwargs["value"]["error_type"] == "PermanentModerationError"
    assert kwargs["value"]["source"] == {
        "topic": "moderation.requests",
        "partition": 0,
        "offset": 12,
    }
    task = db_fetchrow("SELECT status FROM moderation_results WHERE id = $1", task_id)
    assert task["status"] == "failed"


@pytest.mark.integration
def test_worker_exhausted_retries_go_to_dlq(client, create_ad, monkeypatch) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=1)
    task_id = client.post("/async_predict", json={"item_id": item_id}).json()["task_id"]
    event = load_task_event(item_id, task_id)
    predict = Mock(side_effect=TimeoutError("model timeout"))
    monkeypatch.setattr(moderation_service, "predict_violation", predict)
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    message = SimpleNamespace(
        value=json.dumps(event).encode(),
        key=str(item_id).encode(),
        topic="moderation.requests",
        partition=1,
        offset=25,
    )

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr(moderation_worker.asyncio, "sleep", no_sleep)

    async def process():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            await moderation_worker.process_message(connection, producer, message)
        finally:
            await connection.close()

    asyncio.run(process())
    assert predict.call_count == 3
    producer.send_and_wait.assert_awaited_once()
    assert producer.send_and_wait.await_args.kwargs["value"]["attempts"] == 3
    assert (
        producer.send_and_wait.await_args.kwargs["value"]["error_type"]
        == "TemporaryModerationError"
    )
    task = db_fetchrow("SELECT status FROM moderation_results WHERE id = $1", task_id)
    assert task["status"] == "failed"


@pytest.mark.parametrize("processing_fails", [False, True])
def test_worker_commits_only_after_processing(monkeypatch, processing_fails: bool) -> None:
    message = SimpleNamespace(value=b"event")

    class FakeConsumer:
        commit = AsyncMock()

        def __aiter__(self):
            self.returned = False
            return self

        async def __anext__(self):
            if self.returned:
                raise StopAsyncIteration
            self.returned = True
            return message
        
    consumer = FakeConsumer()
    process_message = AsyncMock(
        side_effect=RuntimeError("processing failed") if processing_fails else None
    )
    monkeypatch.setattr(moderation_worker, "process_message", process_message)
    async def consume():
        await moderation_worker.consume_messages(None, None, consumer)
    if processing_fails:
        with pytest.raises(RuntimeError, match="processing failed"):
            asyncio.run(consume())
        consumer.commit.assert_not_awaited()
    else:
        asyncio.run(consume())
        consumer.commit.assert_awaited_once()


@pytest.mark.parametrize("attempt", [0, 1, 2, 5, 20])
def test_backoff_delay_is_capped_and_jittered(monkeypatch, attempt: int) -> None:
    monkeypatch.setattr(moderation_worker.random, "uniform", lambda _low, _high: 0.25)
    delay = moderation_worker.backoff_delay(attempt)
    base = min(
        moderation_worker.BACKOFF_BASE_S * 2**attempt, moderation_worker.BACKOFF_MAX_S
    )
    assert delay == base + 0.25
    assert base <= delay <= base + moderation_worker.BACKOFF_JITTER_S


def test_backoff_delay_grows_until_cap(monkeypatch) -> None:
    monkeypatch.setattr(moderation_worker.random, "uniform", lambda _low, _high: 0)
    delays = [moderation_worker.backoff_delay(attempt) for attempt in range(6)]
    assert delays == sorted(delays)
    assert delays[-1] == moderation_worker.BACKOFF_MAX_S


@pytest.mark.integration
def test_simple_predict_writes_audit_record(client, create_ad, monkeypatch, tmp_path) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=0)
    audit_file = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "LOG_FILE", audit_file)
    response = client.get("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    record = json.loads(audit_file.read_text(encoding="utf-8").splitlines()[0])
    assert record["item_id"] == item_id
    assert record["result"] is True
    assert record["endpoint"] == "/simple_predict"
    assert "timestamp" in record


@pytest.mark.integration
def test_close_item_deletes_results_and_invalidates_cache(client, create_ad) -> None:
    _, item_id = create_ad(is_verified=False, images_qty=0)
    task_id = db_fetchval(
        """
        INSERT INTO moderation_results (item_id, status, is_violation)
        VALUES ($1, 'completed', TRUE)
        RETURNING id
        """,
        item_id,
    )

    assert client.get("/simple_predict", params={"item_id": item_id}).json() is True
    assert client.get(f"/moderation_result/{task_id}").status_code == 200

    response = client.post("/close", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() == {"item_id": item_id, "is_closed": True}
    assert db_fetchrow(
        "SELECT id FROM moderation_results WHERE id = $1",
        task_id,
    ) is None
    assert client.get("/simple_predict", params={"item_id": item_id}).status_code == 404
    assert client.get(f"/moderation_result/{task_id}").status_code == 404
    assert client.post("/async_predict", json={"item_id": item_id}).status_code == 404


@pytest.mark.integration
def test_close_returns_404_for_missing_item(client) -> None:
    response = client.post("/close", params={"item_id": 2_000_000_000})
    assert response.status_code == 404


@pytest.mark.integration
def test_create_item_for_missing_user():
    from errors import UserNotFoundError

    async def create():
        connection = await asyncpg.connect(DATABASE_URL)
        try:
            with pytest.raises(UserNotFoundError, match="Пользователь не найден"):
                await ItemRepository(connection).create(
                    seller_id=2_147_483_647, name="Товар", description="Описание",
                    category=1, images_qty=0,
                )
        finally:
            await connection.close()

    asyncio.run(create())
