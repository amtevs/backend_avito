import json
import logging
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)
LOG_FILE = Path(__file__).resolve().parents[1] / "logs" / "predictions.jsonl"


def write_prediction_audit(item_id: int, result: bool, endpoint: str) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "result": result,
        "endpoint": endpoint,
    }
    try:
        LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
        with LOG_FILE.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        logger.exception("Не удалось записать аудит предсказания")
