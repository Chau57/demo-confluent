"""
backend/routers/products.py
───────────────────────────
GET /api/products  — product catalog from source DB.
"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Product
from schemas import ProductResponse

router = APIRouter(prefix="/products", tags=["Products"])


@router.get(
    "",
    response_model=list[ProductResponse],
    summary="List products",
    description="Return products from the source database, with optional category and name filters.",
)
async def list_products(
    category: str | None = Query(None, description="Filter by category (exact match)"),
    q: str | None = Query(None, description="Case-insensitive substring search on product name"),
    limit: int = Query(500, ge=1, le=5000),
    db: AsyncSession = Depends(get_source_db),
) -> list[ProductResponse]:
    stmt = select(Product)
    if category:
        stmt = stmt.where(Product.category == category.upper())
    if q:
        stmt = stmt.where(Product.name.ilike(f"%{q}%"))
    stmt = stmt.order_by(Product.sku).limit(limit)

    result = await db.execute(stmt)
    return result.scalars().all()
