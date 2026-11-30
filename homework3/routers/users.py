from fastapi import APIRouter, HTTPException, Query, Request
from repositories.items import ItemRepository
from services.moderation import predict_violation

router = APIRouter()

@router.get("/simple_predict", response_model=bool)
async def simple_predict(request: Request, item_id: int = Query(..., ge=1)) -> bool:
    async with request.app.state.db_pool.acquire() as connection:
        item = await ItemRepository(connection).get_for_prediction(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return predict_violation(
        is_verified_seller=item["is_verified_seller"],
        images_qty=item["images_qty"],
    )
