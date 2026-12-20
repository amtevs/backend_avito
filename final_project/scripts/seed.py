import asyncio
import json
from pathlib import Path

import asyncpg

import settings


async def main() -> None:
    connection = await asyncpg.connect(settings.DATABASE_URL)
    try:
        async with connection.transaction():
            seller_id = await connection.fetchval(
                "SELECT id FROM users WHERE first_name = 'k6' AND last_name = 'load_test' LIMIT 1"
            )
            if seller_id is None:
                seller_id = await connection.fetchval(
                    """INSERT INTO users (first_name, last_name, is_verified)
                       VALUES ('k6', 'load_test', FALSE) RETURNING id"""
                )
            rows = await connection.fetch(
                """SELECT id FROM advertisements WHERE seller_id = $1 AND is_closed = FALSE
                   ORDER BY id LIMIT 1000""",
                seller_id,
            )
            ids = [row["id"] for row in rows]
            if len(ids) < 1000:
                added = await connection.fetch(
                    """INSERT INTO advertisements (seller_id, name, description, category, images_qty)
                       SELECT $1, 'k6 item ' || n, 'Load test', n % 3, n % 2
                       FROM generate_series($2::int, 1000) AS n RETURNING id""",
                    seller_id,
                    len(ids) + 1,
                )
                ids.extend(row["id"] for row in added)
    finally:
        await connection.close()

    path = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"
    path.write_text(json.dumps(ids), encoding="utf-8")
    print(f"Сохранено {len(ids)} идентификаторов в {path}")


if __name__ == "__main__":
    asyncio.run(main())
