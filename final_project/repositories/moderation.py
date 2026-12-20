from uuid import uuid4
import asyncpg
from repositories.outbox import OutboxPostgresStorage
from storages.postgres import ModerationPostgresStorage


class ModerationRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection
        self._storage = ModerationPostgresStorage(connection)

    async def create_pending_task(self, item_id: int) -> asyncpg.Record | None:
        async with self._connection.transaction():
            task = await self._storage.create_pending_task(item_id)
            if task is None:
                return None
            event_id = uuid4()
            payload = {
                "task_id": task["task_id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }
            await OutboxPostgresStorage().insert(
                connection=self._connection, topic="moderation.requests",
                key=str(item_id), payload=payload, event_id=event_id,
            )
        return task

    async def get_result(self, task_id: int) -> dict | None:
        return await self._storage.get_result(task_id)
