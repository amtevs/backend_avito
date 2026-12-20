from fastapi import APIRouter, BackgroundTasks, HTTPException, Path, Query, Request, Depends
from pydantic import BaseModel, ConfigDict, Field
from clients.postgres import acquire_pool_connection
from errors import ModelBusyError, ModelError
from repositories.moderation import ModerationRepository
from repositories.predictions import PredictionRepository
from services.audit import write_prediction_audit
from services.moderation import assess_sync_prediction

router = APIRouter()
PG_INT_MAX = 2_147_483_647


def check_id_text(value: str, field: str) -> None:
    if not value.isascii() or not value.isdecimal():
        raise HTTPException(status_code=400, detail=[{"field": field, "message": "Ожидается целое число"}])


async def validated_item_id(request: Request, item_id: int = Query(..., ge=1, le=PG_INT_MAX)) -> int:
    check_id_text(request.query_params["item_id"], "query.item_id")
    return item_id


async def validated_task_id(request: Request, task_id: int = Path(..., ge=1, le=PG_INT_MAX)) -> int:
    check_id_text(request.path_params["task_id"], "path.task_id")
    return task_id


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int = Field(ge=1, le=PG_INT_MAX)
    is_verified_seller: bool
    item_id: int = Field(ge=1, le=PG_INT_MAX)
    name: str
    description: str
    category: int
    images_qty: int


class AsyncPredictRequest(BaseModel):
    item_id: int = Field(strict=True, ge=1, le=PG_INT_MAX)


class AsyncPredictResponse(BaseModel):
    task_id: int
    status: str


class ModerationResultResponse(BaseModel):
    task_id: int
    status: str
    is_violation: bool | None
    error_message: str | None


@router.post("/predict", response_model=bool)
async def predict(data: PredictRequest, background_tasks: BackgroundTasks) -> bool:
    try:
        result = await assess_sync_prediction(
            is_verified_seller=data.is_verified_seller,
            images_qty=data.images_qty,
        )
    except ModelBusyError as error:
        raise HTTPException(
            status_code=503, detail="Модель занята. Повторите запрос позже.",
            headers={"Retry-After": "1"},
        ) from error
    except (TimeoutError, ModelError) as error:
        raise HTTPException(status_code=503, detail="Модель недоступна. Попробуйте /async_predict.") from error
    background_tasks.add_task(
        write_prediction_audit,
        data.item_id,
        result,
        "/predict",
    )
    return result


@router.get("/simple_predict", response_model=bool)
async def simple_predict(
    request: Request,
    background_tasks: BackgroundTasks,
    item_id: int = Depends(validated_item_id),
) -> bool:
    try:
        result = await PredictionRepository(request.app.state.db_pool).get_prediction(item_id)
    except ModelBusyError as error:
        raise HTTPException(
            status_code=503, detail="Модель занята. Повторите запрос позже.",
            headers={"Retry-After": "1"},
        ) from error
    except (TimeoutError, ModelError) as error:
        raise HTTPException(status_code=503, detail="Модель недоступна. Попробуйте /async_predict.") from error
    if result is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    background_tasks.add_task(
        write_prediction_audit,
        item_id,
        result,
        "/simple_predict",
    )
    return result


@router.post("/async_predict", response_model=AsyncPredictResponse)
async def async_predict(data: AsyncPredictRequest, request: Request) -> AsyncPredictResponse:
    async with acquire_pool_connection(request.app.state.db_pool) as connection:
        moderation_repository = ModerationRepository(connection)
        task = await moderation_repository.create_pending_task(data.item_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return AsyncPredictResponse(task_id=task["task_id"], status="pending")


@router.get("/moderation_result/{task_id}", response_model=ModerationResultResponse)
async def moderation_result(request: Request, task_id: int = Depends(validated_task_id)) -> ModerationResultResponse:
    task = await PredictionRepository(request.app.state.db_pool).get_task_result(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return ModerationResultResponse(
        task_id=task["task_id"],
        status=task["status"],
        is_violation=task["is_violation"],
        error_message=task["error_message"],
    )


@router.post("/close")
async def close_item(request: Request, item_id: int = Depends(validated_item_id)) -> dict[str, int | bool]:
    closed = await PredictionRepository(request.app.state.db_pool).close_item(item_id)
    if not closed:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return {"item_id": item_id, "is_closed": True}
