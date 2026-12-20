import asyncio
import random
from time import perf_counter
import settings
from errors import ModelBusyError, ModelError
from observability.metrics import (
    MODEL_PREDICTION_DURATION_SECONDS,
    MODEL_PREDICTIONS_TOTAL,
    MODEL_IN_FLIGHT,
    MODEL_REJECTED_TOTAL,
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

_model_semaphore = None
_model_loop = None


async def assess_sync_prediction(is_verified_seller: bool, images_qty: int) -> bool:
    global _model_semaphore, _model_loop
    semaphore = None
    if settings.MODEL_MAX_CONCURRENCY > 0:
        loop = asyncio.get_running_loop()
        if _model_semaphore is None or _model_loop is not loop:
            _model_semaphore = asyncio.Semaphore(settings.MODEL_MAX_CONCURRENCY)
            _model_loop = loop
        semaphore = _model_semaphore
        try:
            async with asyncio.timeout(settings.MODEL_QUEUE_TIMEOUT_S):
                await semaphore.acquire()
        except TimeoutError as error:
            MODEL_REJECTED_TOTAL.inc()
            raise ModelBusyError("Все места модели заняты") from error

    MODEL_IN_FLIGHT.inc()
    try:
        return await assess_prediction(is_verified_seller, images_qty)
    finally:
        MODEL_IN_FLIGHT.dec()
        if semaphore is not None:
            semaphore.release()
