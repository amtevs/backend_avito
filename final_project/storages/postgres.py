import asyncpg


class ItemPostgresStorage:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> int:
        item_id = await self._connection.fetchval(
            """
            INSERT INTO advertisements (
                seller_id, name, description, category, images_qty
            )
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )
        return item_id

    async def get_for_prediction(self, item_id: int) -> asyncpg.Record | None:
        return await self._connection.fetchrow(
            """
            SELECT
                advertisements.id AS item_id,
                advertisements.name,
                advertisements.description,
                advertisements.category,
                advertisements.images_qty,
                users.id AS seller_id,
                users.is_verified AS is_verified_seller,
                users.violations_qty
            FROM advertisements
            JOIN users ON users.id = advertisements.seller_id
            WHERE advertisements.id = $1
                AND advertisements.is_closed = FALSE
            """,
            item_id,
        )

    async def close(self, item_id: int) -> list[int] | None:
        async with self._connection.transaction():
            item = await self._connection.fetchrow(
                "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id",
                item_id,
            )
            if item is None:
                return None

            task_ids = await self._connection.fetch(
                "SELECT id FROM moderation_results WHERE item_id = $1",
                item_id,
            )
            await self._connection.execute(
                "DELETE FROM moderation_results WHERE item_id = $1",
                item_id,
            )

        return [row["id"] for row in task_ids]


class ModerationPostgresStorage:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create_pending_task(self, item_id: int) -> asyncpg.Record | None:
        return await self._connection.fetchrow(
            """
            INSERT INTO moderation_results (item_id, status)
            SELECT id, 'pending' FROM advertisements
            WHERE id = $1 AND is_closed = FALSE
            RETURNING id AS task_id, created_at
            """,
            item_id,
        )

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
