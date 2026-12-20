import asyncio
import random
from time import perf_counter
import settings
from errors import ModelError
from observability.metrics import (
    MODEL_PREDICTION_DURATION_SECONDS,
    MODEL_PREDICTIONS_TOTAL,
)


def predict_violation(is_verified_seller: bool, images_qty: int) -> bool:
    if random.random() < settings.MODEL_FAILURE_RATE:
        raise ModelError("Модель временно недоступна")
    return not is_verified_seller and images_qty == 0


async def wait_for_model() -> None:
    await asyncio.sleep(
        random.uniform(settings.MODEL_DELAY_MIN_S, settings.MODEL_DELAY_MAX_S)
    )


async def assess_prediction(is_verified_seller: bool, images_qty: int) -> bool:
    started = perf_counter()
    try:
        async with asyncio.timeout(settings.MODEL_TIMEOUT_S):
            await wait_for_model()
            result = predict_violation(is_verified_seller, images_qty)
    except TimeoutError:
        MODEL_PREDICTIONS_TOTAL.labels("timeout").inc()
        raise
    except Exception:
        MODEL_PREDICTIONS_TOTAL.labels("error").inc()
        raise
    else:
        MODEL_PREDICTIONS_TOTAL.labels("violation" if result else "ok").inc()
        return result
    finally:
        MODEL_PREDICTION_DURATION_SECONDS.observe(perf_counter() - started)
