from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Category, Product
from schemas import ProductResponse

router = APIRouter(prefix="/products", tags=["Products"])


@router.get("", response_model=list[ProductResponse])
async def list_products(
    category: str | None = Query(None),
    q: str | None = Query(None),
    limit: int = Query(500, ge=1, le=5000),
    db: AsyncSession = Depends(get_source_db),
) -> list[ProductResponse]:
    stmt = (
        select(Product, Category)
        .join(Category, Category.category_id == Product.category_id)
        .where(Product.active.is_(True))
    )
    if category:
        stmt = stmt.where(Category.name == category)
    if q:
        stmt = stmt.where(Product.name.ilike(f"%{q}%") | Product.sku.ilike(f"%{q}%"))
    rows = (await db.execute(stmt.order_by(Product.sku).limit(limit))).all()
    return [
        ProductResponse(
            product_id=product.product_id, sku=product.sku, category_id=category_row.category_id,
            category=category_row.name, name=product.name, unit_price_vnd=product.unit_price,
            low_stock_threshold=product.low_stock_threshold, active=product.active,
        )
        for product, category_row in rows
    ]
