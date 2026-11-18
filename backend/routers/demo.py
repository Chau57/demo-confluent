import uuid

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.services import comparison
from database import get_optional_serving_db, get_source_db
from schemas import InventoryComparisonResponse

router = APIRouter(prefix="/demo", tags=["Demo dashboard"])


@router.get(
    "/comparison",
    response_model=InventoryComparisonResponse,
    summary="Compare source, replica and Flink output for one store",
    description=(
        "Read-only. Returns each product's committed source stock next to the CDC replica "
        "and the Flink-derived availability, plus whether each layer has caught up."
    ),
)
async def inventory_comparison(
    store_id: uuid.UUID = Query(...),
    source: AsyncSession = Depends(get_source_db),
    serving: AsyncSession | None = Depends(get_optional_serving_db),
) -> InventoryComparisonResponse:
    return await comparison.compare_inventory(source, serving, store_id)
