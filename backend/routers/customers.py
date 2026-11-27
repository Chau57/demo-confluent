import uuid

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_source_db
from models import Customer
from schemas import CustomerLoginRequest, CustomerResponse, CustomerWrite

router = APIRouter(prefix="/customers", tags=["Customers"])


@router.post("/login", response_model=CustomerResponse)
async def login_customer(
    body: CustomerLoginRequest, db: AsyncSession = Depends(get_source_db),
) -> Customer:
    """Demo storefront sign-in using an existing customer's email or phone."""
    contact = body.contact.lower()
    customer = (await db.execute(
        select(Customer).where(
            Customer.active.is_(True),
            or_(func.lower(Customer.email) == contact, Customer.phone == body.contact),
        )
    )).scalar_one_or_none()
    if not customer:
        raise HTTPException(status_code=401, detail="Email or phone was not found")
    return customer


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


async def _commit(db: AsyncSession, message: str) -> None:
    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise HTTPException(status_code=409, detail=message) from exc


@router.post("", response_model=CustomerResponse, status_code=201)
async def create_customer(body: CustomerWrite, db: AsyncSession = Depends(get_source_db)) -> Customer:
    customer = Customer(**body.model_dump(), active=True)
    db.add(customer)
    await _commit(db, "Email or phone is already used by another customer")
    await db.refresh(customer)
    return customer


@router.put("/{customer_id}", response_model=CustomerResponse)
async def update_customer(
    customer_id: uuid.UUID, body: CustomerWrite, db: AsyncSession = Depends(get_source_db),
) -> Customer:
    customer = await db.get(Customer, customer_id)
    if not customer or not customer.active:
        raise HTTPException(status_code=404, detail="Customer not found")
    for field, value in body.model_dump().items():
        setattr(customer, field, value)
    await _commit(db, "Email or phone is already used by another customer")
    await db.refresh(customer)
    return customer


@router.delete("/{customer_id}", status_code=204)
async def deactivate_customer(customer_id: uuid.UUID, db: AsyncSession = Depends(get_source_db)) -> None:
    customer = await db.get(Customer, customer_id)
    if not customer or not customer.active:
        raise HTTPException(status_code=404, detail="Customer not found")
    customer.active = False
    await db.commit()
