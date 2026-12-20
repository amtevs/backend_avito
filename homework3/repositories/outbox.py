import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import asyncpg
from observability.tracing import trace_id


@dataclass(frozen=True)
class OutboxPostgresStorage:
    async def get_unpublished_stats(self, connection: asyncpg.Connection) -> tuple[int, float]:
        row = await connection.fetchrow(
            """
            SELECT COUNT(*) AS count,
                   COALESCE(EXTRACT(EPOCH FROM (now() - MIN(created_at))), 0) AS age
            FROM outbox
            WHERE published_at IS NULL
            """
        )
        return row["count"], float(row["age"])

    async def insert(
        self,
        connection: asyncpg.Connection,
        topic: str,
        key: str,
        payload: Mapping[str, Any],
        event_id: UUID | None = None,
    ) -> UUID:
        event_id = event_id or uuid4()
        query = """
            INSERT INTO outbox (event_id, topic, key, payload, trace_id)
            VALUES ($1::UUID, $2::TEXT, $3::TEXT, $4::JSONB, $5::TEXT)
        """
        body = {"event_id": str(event_id), **payload}
        await connection.execute(
            query,
            event_id,
            topic,
            key,
            json.dumps(body, ensure_ascii=False, default=str),
            trace_id.get(),
        )
        return event_id

    async def select_unpublished_for_update(
        self,
        connection: asyncpg.Connection,
        limit: int,
    ) -> Sequence[Mapping[str, Any]]:
        query = """
            SELECT event_id, topic, key, payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1::INTEGER
            FOR UPDATE SKIP LOCKED
        """
        rows = await connection.fetch(query, limit)
        return [
            {
                **dict(row),
                "payload": (
                    json.loads(row["payload"])
                    if isinstance(row["payload"], str)
                    else row["payload"]
                ),
            }
            for row in rows
        ]

    async def mark_published(
        self,
        connection: asyncpg.Connection,
        event_ids: Sequence[UUID],
    ) -> None:
        query = """
            UPDATE outbox
            SET published_at = now()
            WHERE event_id = ANY($1::UUID[])
        """
        await connection.execute(query, list(event_ids))
