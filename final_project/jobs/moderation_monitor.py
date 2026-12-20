import asyncio
import fcntl
import json
from datetime import datetime, timezone
from pathlib import Path
import asyncpg
import settings

PROJECT_DIR = Path(__file__).resolve().parents[1]
LOGS_DIR = PROJECT_DIR / "logs"
LOG_FILE = LOGS_DIR / "moderation_monitor.log"
LOCK_FILE = LOGS_DIR / "moderation_monitor.lock"
ALERT_AGE_S = 10 * 60


async def collect_metrics() -> dict:
    connection = None
    try:
        connection = await asyncpg.connect(settings.DATABASE_URL)
        row = await connection.fetchrow("""
            SELECT
                (SELECT COUNT(*)
                 FROM moderation_results
                 WHERE status = 'pending') AS pending_count,
                (SELECT EXTRACT(EPOCH FROM now() - MIN(created_at))::DOUBLE PRECISION
                 FROM moderation_results
                 WHERE status = 'pending') AS pending_oldest_age_seconds,
                (SELECT COUNT(*)
                 FROM outbox
                 WHERE published_at IS NULL) AS outbox_unpublished_count,
                (SELECT EXTRACT(EPOCH FROM now() - MIN(created_at))::DOUBLE PRECISION
                 FROM outbox
                 WHERE published_at IS NULL) AS outbox_oldest_age_seconds,
                (SELECT COUNT(*)
                 FROM moderation_results
                 WHERE status = 'failed'
                   AND processed_at >= now() - INTERVAL '1 hour') AS failed_last_hour_count
            """)
        pending_age = row["pending_oldest_age_seconds"]
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "ok": True,
            "pending_count": row["pending_count"],
            "pending_oldest_age_seconds": pending_age,
            "outbox_unpublished_count": row["outbox_unpublished_count"],
            "outbox_oldest_age_seconds": row["outbox_oldest_age_seconds"],
            "failed_last_hour_count": row["failed_last_hour_count"],
            "alert": pending_age is not None and pending_age > ALERT_AGE_S,
        }
    except Exception as error:
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "ok": False,
            "error": str(error),
        }
    finally:
        if connection is not None:
            try:
                await connection.close()
            except Exception:
                pass


def main() -> int:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open("a", encoding="utf-8") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0

        record = asyncio.run(collect_metrics())
        with LOG_FILE.open("a", encoding="utf-8") as log_file:
            log_file.write(json.dumps(record, ensure_ascii=False) + "\n")
        print(json.dumps(record, ensure_ascii=False))
        return 0 if record["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
