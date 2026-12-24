"""Returns partner API. Its schema can be made to shift without warning.

Drift modes: none, add_column, rename_column (quantity -> qty), type_change (quantity -> "2 pcs").
Set DRIFT_MODE at start, or PUT /admin/drift/{mode} while it runs. The database comes from DATABASE_URL
or the usual PG* variables.
"""

import os
from typing import Literal

import psycopg
from fastapi import FastAPI, Query
from psycopg.rows import dict_row

DriftMode = Literal["none", "add_column", "rename_column", "type_change"]

app = FastAPI(title="Returns partner")
state = {"drift": os.environ.get("DRIFT_MODE") or "none"}


def apply_drift(row: dict, mode: str) -> dict:
    row = dict(row)
    if mode == "add_column":
        row["warehouse_code"] = f"WH{row['return_id'] % 7}"
    elif mode == "rename_column":
        row["qty"] = row.pop("quantity")
    elif mode == "type_change":
        row["quantity"] = f"{row['quantity']} pcs"
    return row


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "drift": state["drift"]}


@app.get("/v1/returns")
def returns(after: int = Query(0, ge=0), limit: int = Query(5000, ge=1, le=10000)) -> dict:
    with psycopg.connect(os.environ.get("DATABASE_URL", ""), row_factory=dict_row) as conn:
        rows = conn.execute(
            "SELECT event_id, return_id, order_item_id, quantity, reason, returned_at"
            " FROM partner.returns WHERE event_id > %s ORDER BY event_id LIMIT %s",
            (after, limit),
        ).fetchall()
    for row in rows:
        row["returned_at"] = row["returned_at"].isoformat()
    return {"data": [apply_drift(r, state["drift"]) for r in rows], "has_more": len(rows) == limit}


@app.put("/admin/drift/{mode}")
def set_drift(mode: DriftMode) -> dict:
    state["drift"] = mode
    return {"drift": mode}
