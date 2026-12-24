from contextlib import asynccontextmanager
from datetime import datetime, timezone
import hashlib
import json
from fastapi import FastAPI, Header, HTTPException, Query, status
from pydantic import BaseModel, Field

from db import (
    count_events,
    get_idempotent_record,
    init_db,
    insert_event_idempotent,
    list_events_db,
)

@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield

app = FastAPI(title="fde-week2-api", version="0.1.0", lifespan=lifespan)

class HealthEventIn(BaseModel):
    service_name: str = Field(min_length=1, max_length=100)
    status: str = Field(pattern="^(ok|degraded|down)$")
    latency_ms: int = Field(ge=0)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "events_stored": count_events()}


@app.post("/events", status_code=201)
def ingest_events(
    payload: HealthEventIn,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    if not idempotency_key:
        raise HTTPException(status_code=400, detail="Idempotency-Key header required")

    payload_hash = hashlib.sha256(
        json.dumps(payload.model_dumps(), sort_keys=True).encode("utf-8")
    ).hexdigest()

    existing = get_idempotent_record(idempotency_key)
    if existing:
        stored_hash, stored_response = existing
        if stored_hash != payload_hash:
            raise HTTPException(status_code=400, detail="Idempotency-Key payload mismatch")
        return stored_response
    
    received_at = datetime.now(timezone.utc).isoformat()
    return insert_event_idempotent(
        idempotency_key=idempotency_key,
        payload_hash=payload_hash,
        service_name=payload.service_name,
        status=payload.status,
        latency_ms=payload.latency_ms,
        received_at=received_at,
    )


@app.get("/events")
def list_events(
    service_name: str | None = Query(default=None),
    limit: int = Query(default=10, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> dict:
    total, items = list_events_db(
        service_name=service_name,
        limit=limit,
        offset=offset,
    )
    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "items": items,
    }
