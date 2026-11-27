import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Category, Product
from schemas import CategoryResponse, ProductResponse, ProductWrite

router = APIRouter(prefix="/products", tags=["Products"])


def _response(product: Product, category: Category) -> ProductResponse:
    return ProductResponse(
        product_id=product.product_id, sku=product.sku, category_id=category.category_id,
        category=category.name, name=product.name, unit_price_vnd=product.unit_price,
        low_stock_threshold=product.low_stock_threshold, active=product.active,
    )


@router.get("/categories", response_model=list[CategoryResponse])
async def list_categories(db: AsyncSession = Depends(get_source_db)) -> list[Category]:
    return (await db.execute(select(Category).order_by(Category.name))).scalars().all()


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
        _response(product, category_row)
        for product, category_row in rows
    ]


async def _category(db: AsyncSession, category_id: uuid.UUID) -> Category:
    category = await db.get(Category, category_id)
    if not category:
        raise HTTPException(status_code=422, detail="Category not found")
    return category


async def _commit(db: AsyncSession) -> None:
    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise HTTPException(status_code=409, detail="Product SKU is already in use") from exc


@router.post("", response_model=ProductResponse, status_code=201)
async def create_product(body: ProductWrite, db: AsyncSession = Depends(get_source_db)) -> ProductResponse:
    category = await _category(db, body.category_id)
    values = body.model_dump()
    values["unit_price"] = values.pop("unit_price_vnd")
    product = Product(**values, active=True)
    db.add(product)
    await _commit(db)
    await db.refresh(product)
    return _response(product, category)


@router.put("/{product_id}", response_model=ProductResponse)
async def update_product(
    product_id: uuid.UUID, body: ProductWrite, db: AsyncSession = Depends(get_source_db),
) -> ProductResponse:
    product = await db.get(Product, product_id)
    if not product or not product.active:
        raise HTTPException(status_code=404, detail="Product not found")
    category = await _category(db, body.category_id)
    values = body.model_dump()
    values["unit_price"] = values.pop("unit_price_vnd")
    for field, value in values.items():
        setattr(product, field, value)
    product.updated_at = datetime.now(timezone.utc)
    await _commit(db)
    await db.refresh(product)
    return _response(product, category)


@router.delete("/{product_id}", status_code=204)
async def deactivate_product(product_id: uuid.UUID, db: AsyncSession = Depends(get_source_db)) -> None:
    product = await db.get(Product, product_id)
    if not product or not product.active:
        raise HTTPException(status_code=404, detail="Product not found")
    product.active = False
    product.updated_at = datetime.now(timezone.utc)
    await db.commit()
