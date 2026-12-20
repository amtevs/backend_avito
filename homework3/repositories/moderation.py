from uuid import uuid4
import asyncpg
from repositories.outbox import OutboxPostgresStorage


class ModerationRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create_pending_task(self, item_id: int) -> asyncpg.Record | None:
        async with self._connection.transaction():
            task = await self._connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id, status)
                SELECT id, 'pending'
                FROM items
                WHERE id = $1 AND is_closed = FALSE
                RETURNING id AS task_id, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event_id = uuid4()
            payload = {
                "task_id": task["task_id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }
            await OutboxPostgresStorage().insert(
                connection=self._connection,
                topic="moderation.requests",
                key=str(item_id),
                payload=payload,
                event_id=event_id,
            )
        return task

    async def get_result(self, task_id: int) -> dict | None:
        row = await self._connection.fetchrow(
            """
            SELECT
                id AS task_id,
                status,
                is_violation,
                error_message
            FROM moderation_results
            WHERE id = $1
            """,
            task_id,
        )
        if row is None:
            return None
        return dict(row)
