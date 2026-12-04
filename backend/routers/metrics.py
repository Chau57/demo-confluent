from typing import Any
from fastapi import APIRouter, Response

from app.services.metrics import metrics

router = APIRouter(tags=["Observability"])


@router.get("/metrics", response_class=Response)
async def get_prometheus_metrics() -> Response:
    return Response(content=metrics.prometheus_format(), media_type="text/plain; version=0.0.4; charset=utf-8")


@router.get("/metrics/json")
async def get_metrics_json() -> dict[str, Any]:
    return metrics.snapshot()
