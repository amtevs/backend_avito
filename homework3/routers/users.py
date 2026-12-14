from fastapi import APIRouter, BackgroundTasks, HTTPException, Path, Query, Request
from pydantic import BaseModel, Field
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from services.audit import write_prediction_audit
from services.moderation import assess_prediction

router = APIRouter()


class PredictRequest(BaseModel):
    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int


class AsyncPredictRequest(BaseModel):
    item_id: int = Field(ge=1)


class AsyncPredictResponse(BaseModel):
    task_id: int
    status: str


class ModerationResultResponse(BaseModel):
    task_id: int
    status: str
    is_violation: bool | None
    error_message: str | None


@router.post("/predict", response_model=bool)
async def predict(
    data: PredictRequest,
    background_tasks: BackgroundTasks,
) -> bool:
    result = await assess_prediction(
        is_verified_seller=data.is_verified_seller,
        images_qty=data.images_qty,
    )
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
    item_id: int = Query(..., ge=1),
) -> bool:
    async with request.app.state.db_pool.acquire() as connection:
        result = await ItemRepository(connection).get_prediction(item_id)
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
async def async_predict(
    data: AsyncPredictRequest, request: Request
) -> AsyncPredictResponse:
    async with request.app.state.db_pool.acquire() as connection:
        moderation_repository = ModerationRepository(connection)
        task = await moderation_repository.create_pending_task(data.item_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return AsyncPredictResponse(task_id=task["task_id"], status="pending")


@router.get("/moderation_result/{task_id}", response_model=ModerationResultResponse)
async def moderation_result(
    request: Request, task_id: int = Path(..., ge=1)
) -> ModerationResultResponse:
    async with request.app.state.db_pool.acquire() as connection:
        task = await ModerationRepository(connection).get_result(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return ModerationResultResponse(
        task_id=task["task_id"],
        status=task["status"],
        is_violation=task["is_violation"],
        error_message=task["error_message"],
    )


@router.post("/close")
async def close_item(request: Request, item_id: int = Query(..., ge=1)) -> dict[str, int | bool]:
    async with request.app.state.db_pool.acquire() as connection:
        closed = await ItemRepository(connection).close(item_id)
    if not closed:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return {"item_id": item_id, "is_closed": True}
