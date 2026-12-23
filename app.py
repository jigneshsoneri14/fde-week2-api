from datetime import datetime, timezone
import hashlib
import json
from fastapi import FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

app = FastAPI(title="fde-week2-api", version="0.1.0")

IDEMPOTENCY_STORE: dict[str, dict] = {}
EVENTS: list[dict] = []

class HealthEventIn(BaseModel):
    service_name: str = Field(min_length=1, max_length=100)
    status: str = Field(pattern="^(ok|degraded|down)$")
    latency_ms: int = Field(ge=0)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "events_stored": len(EVENTS)}

@app.post("/events", status_code=201)
def ingest_events(
    payload: HealthEventIn,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict:
    if not idempotency_key:
        raise HTTPException(status_code=400, detail="Idempotency-Key header required")

    payload_hash = hashlib.sha256(
        json.dumps(payload.model_dump(), sort_keys=True).encode("utf-8")
    ).hexdigest()

    existing = IDEMPOTENCY_STORE.get(idempotency_key)
    if existing:
        if existing["hash"] != payload_hash:
            raise HTTPException(status_code=409, detail="Idempotency-Key payload mismatch")
        return existing["response"]

    record = {
        "id": len(EVENTS) + 1,
        "service_name": payload.service_name,
        "status": payload.status,
        "latency_ms": payload.latency_ms,
        "received_at": datetime.now(timezone.utc).isoformat(),
    }
    EVENTS.append(record)
    IDEMPOTENCY_STORE[idempotency_key] = {"hash": payload_hash, "response": record}
    return record

@app.get("/events")
def list_events(
    service_name: str | None = Query(default=None),
    limit: int = Query(default=10, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> dict:
    filtered = EVENTS
    if service_name:
        filtered = [e for e in EVENTS if e["service_name"] == service_name]

    page = filtered[offset : offset + limit]
    return {
        "total": len(filtered),
        "limit": limit,
        "offset": offset,
        "items": page,
    }