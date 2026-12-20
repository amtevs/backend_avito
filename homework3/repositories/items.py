import asyncpg


class ItemRepository:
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
            INSERT INTO items (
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
                items.id AS item_id,
                items.name,
                items.description,
                items.category,
                items.images_qty,
                users.id AS seller_id,
                users.is_verified AS is_verified_seller,
                users.violations_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1
                AND items.is_closed = FALSE
            """,
            item_id,
        )

    async def close(self, item_id: int) -> list[int] | None:
        async with self._connection.transaction():
            item = await self._connection.fetchrow(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id",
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
