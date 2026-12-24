from typing import final
import json
from pathlib import Path
import sqlite3

DB_PATH = Path("events.db")



def get_connection(db_path: Path = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: Path = DB_PATH) -> None:
    conn = get_connection(db_path)
    try:
        with conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    service_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    latency_ms INTEGER NOT NULL,
                    received_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    idempotency_key TEXT PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    response_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_events_service_id
                    ON events (service_name, id DESC);
                """
            )
    finally:
        conn.close()

def count_events(db_path: Path = DB_PATH) -> int:
    conn = get_connection(db_path)
    try:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM events").fetchone()
        return int(row["cnt"])
    finally:
        conn.close()

def get_idempotent_record(
    idempotency_key: str, db_path: Path = DB_PATH
) -> tuple[str, dict] | None:
    conn = get_connection(db_path)
    try:
        row = conn.execute(
            """
            SELECT payload_hash, response_json
            FROM idempotency_keys
            WHERE idempotency_keys = ?
            """,
            (idempotency_key,),
        ).fetchone()
        if not row:
            return None
        return row["payload_hash"], json.loads(row["response_json"])
    finally:
        conn.close()


def insert_event_idempotent(
    idempotency_key: str,
    payload_hash: str,
    service_name: str,
    status: str,
    latency_ms: int,
    received_at: str,
    db_path: Path = DB_PATH,
) -> dict:
    conn = get_connection(db_path)
    try:
        with conn:
            cur = conn.execute(
                """
                INSERT INTO events (service_name, status, latency_ms, received_at)
                VALUES (?, ?, ?, ?)
                """,
                (service_name, status, latency_ms, received_at),
            )
            record = {
                "id": cur.lastrowid,
                "service_name": service_name,
                "status": status,
                "latency_ms": latency_ms,
                "received_at": received_at,
            }
            conn.execute(
                """
                INSERT INTO idempotenct_keys (idempotency_key, payload_hash, response_json)
                VALUES (?, ?, ?)
                """,
                (idempotency_key, payload_hash, json.dumps(record)),
            )
            return record
    finally:
        conn.close()


def list_events_db(
    service_name: str | None,
    limit: int,
    offset: int,
    db_path: Path = DB_PATH,
) -> tuple[int, list[dict]]:
    conn = get_connection(db_path)
    try:
        if service_name:
            total = int(
                conn.execute(
                    "SELECT COUNT(*) AS cnt FROM events WHERE service_name = ?",
                    (service_name,),
                ).fetchone()["cnt"]
            )
            rows = conn.execute(
                """
                SELECT id, service_name, status, latency_ms, received_at
                FROM events
                WHERE service_name = ?
                ORDER BY id DESC
                LIMIT ? OFFSET ?
                """,
                (service_name, limit, offset)
            ).fetchall()
        else:
            total = int(
                conn.execute("SELECT COUNT(*) AS cnt FROM events").fetchone()["cnt"]
            )
            rows = conn.execute(
                """
                SELECT id, service_name, status, latency_ms, received_at
                FROM events
                ORDER BY id DESC
                LIMIT ? OFFSET ?
                """,
                (limit, offset),
            ).fetchall()
        
        items = [dict(r) for r in rows]
        return total, items
    finally:
        conn.close()