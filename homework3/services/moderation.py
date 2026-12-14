import asyncio
import random
import settings


def predict_violation(is_verified_seller: bool, images_qty: int) -> bool:
    return not is_verified_seller and images_qty == 0


async def wait_for_model() -> None:
    await asyncio.sleep(
        random.uniform(settings.PREDICTION_DELAY_MIN_S, settings.PREDICTION_DELAY_MAX_S)
    )


async def assess_prediction(is_verified_seller: bool, images_qty: int) -> bool:
    await wait_for_model()
    return predict_violation(is_verified_seller, images_qty)
