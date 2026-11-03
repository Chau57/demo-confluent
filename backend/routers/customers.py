from fastapi import APIRouter, Depends, Query
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Customer
from schemas import CustomerResponse

router = APIRouter(prefix="/customers", tags=["Customers"])


@router.get("", response_model=list[CustomerResponse])
async def list_customers(
    q: str | None = Query(None), limit: int = Query(100, ge=1, le=500),
    db: AsyncSession = Depends(get_source_db),
) -> list[CustomerResponse]:
    stmt = select(Customer).where(Customer.active.is_(True))
    if q:
        stmt = stmt.where(or_(
            Customer.name.ilike(f"%{q}%"), Customer.email.ilike(f"%{q}%"),
            Customer.phone.ilike(f"%{q}%"),
        ))
    return (await db.execute(stmt.order_by(Customer.name).limit(limit))).scalars().all()
