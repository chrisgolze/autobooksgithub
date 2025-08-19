# app.py — lean Autobook API (SQLModel + FastAPI)
# Features:
# - POST /ingest/transaction  (single txn)
# - POST /ingest/csv          (bulk CSV: date,description,amount,account)
# - GET  /queue               (robust; handles old/new reason formats)
# - POST /queue/{id}/resolve  (mark exception resolved)
# - GET  /metrics             (simple totals)

from __future__ import annotations

import csv
import io
import datetime as dt
from typing import List, Optional

from fastapi import FastAPI, UploadFile, File, HTTPException
from pydantic import BaseModel

from sqlmodel import (
    SQLModel,
    Field,
    Session,
    select,
    create_engine,
)
from sqlalchemy import Column, JSON, func  # for JSON column + aggregations


# -----------------------------------------------------------------------------
# FastAPI app
# -----------------------------------------------------------------------------
app = FastAPI(title="Autobook API", version="0.2.0")


# -----------------------------------------------------------------------------
# Models (SQLModel over SQLite)
# -----------------------------------------------------------------------------
class Transaction(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    date: dt.date
    description: str
    amount: float
    account: str


class ExceptionItem(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    txn_id: int
    # Some older rows might have stored this as a plain string; new rows use dict.
    reason: Optional[dict] = Field(default=None, sa_column=Column(JSON))
    impact_usd: float
    # store suggestions as JSON list (optional)
    suggestions: Optional[List[str]] = Field(default=None, sa_column=Column(JSON))
    resolved: bool = Field(default=False)


# -----------------------------------------------------------------------------
# DB setup
# -----------------------------------------------------------------------------
engine = create_engine("sqlite:///./autobook.db", echo=False)
SQLModel.metadata.create_all(engine)


# -----------------------------------------------------------------------------
# Schemas (requests)
# -----------------------------------------------------------------------------
class TransactionIn(BaseModel):
    date: str                  # "YYYY-MM-DD"
    description: str
    amount: float
    account: str


class ResolveIn(BaseModel):
    mark_resolved: bool = True


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def _parse_date(d: str) -> dt.date:
    # accept "YYYY-MM-DD" or ISO datetime, normalize to date
    d = d.strip()
    if len(d) == 10:
        return dt.datetime.strptime(d, "%Y-%m-%d").date()
    try:
        return dt.datetime.fromisoformat(d.replace("Z", "+00:00")).date()
    except ValueError:
        raise HTTPException(status_code=422, detail=f"Bad date format: {d}")


def _enqueue_negative_amount_exception(s: Session, t: Transaction) -> None:
    """Demo rule: negative amount ⇒ create an exception."""
    if t.amount < 0:
        ex = ExceptionItem(
            txn_id=t.id,
            reason={"type": "negative_amount"},
            impact_usd=abs(t.amount),
            suggestions=["Check refund or chargeback"],
        )
        s.add(ex)
        s.commit()


# -----------------------------------------------------------------------------
# Routes
# -----------------------------------------------------------------------------
@app.post("/ingest/transaction")
def ingest_transaction(txn: TransactionIn):
    with Session(engine) as s:
        t = Transaction(
            date=_parse_date(txn.date),
            description=txn.description,
            amount=txn.amount,
            account=txn.account,
        )
        s.add(t)
        s.commit()
        s.refresh(t)

        _enqueue_negative_amount_exception(s, t)

        return {"status": "ok", "transaction_id": t.id}


@app.post("/ingest/csv")
async def ingest_csv(file: UploadFile = File(...)):
    """Bulk ingest CSV with columns: date,description,amount,account."""
    if not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Please upload a .csv file")

    raw = await file.read()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")

    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        raise HTTPException(status_code=400, detail="Empty CSV or missing header row")

    required = {"date", "description", "amount", "account"}
    missing = required - set(n.strip().lower() for n in reader.fieldnames)
    if missing:
        raise HTTPException(
            status_code=400,
            detail=f"CSV missing required columns: {', '.join(sorted(missing))}",
        )

    results: List[dict] = []
    with Session(engine) as s:
        for idx, row in enumerate(reader, start=1):
            try:
                t = Transaction(
                    date=_parse_date(row["date"]),
                    description=row["description"],
                    amount=float(row["amount"]),
                    account=row["account"],
                )
                s.add(t)
                s.commit()
                s.refresh(t)

                _enqueue_negative_amount_exception(s, t)
                results.append({"row": idx, "status": "ok", "txn_id": t.id})
            except Exception as e:
                results.append({"row": idx, "status": "skipped", "error": str(e)})

    processed = sum(1 for r in results if r["status"] == "ok")
    return {"count": processed, "results": results}


@app.get("/queue")
def get_queue():
    """List unresolved exceptions, robust to old rows where `reason` was a string."""
    with Session(engine) as s:
        rows = s.exec(
            select(
                ExceptionItem.id,
                ExceptionItem.reason,
                ExceptionItem.impact_usd,
                ExceptionItem.txn_id,
                ExceptionItem.suggestions,
            ).where(ExceptionItem.resolved == False)
             .order_by(ExceptionItem.impact_usd.desc())
        ).all()

        out: List[dict] = []
        for rid, reason, impact, txn_id, suggestions in rows:
            # reason may be dict (new) or str (old) — normalize to text "type"
            if isinstance(reason, dict):
                rtype = reason.get("type") or "unknown"
            else:
                rtype = str(reason) if reason is not None else "unknown"

            out.append({
                "exception_id": int(rid),
                "reason": rtype,
                "impact_usd": float(impact) if impact is not None else 0.0,
                "txn_id": int(txn_id),
                "suggestions": suggestions or [],
            })
        return out


@app.post("/queue/{exception_id}/resolve")
def resolve_exception(exception_id: int, body: ResolveIn):
    with Session(engine) as s:
        ex = s.get(ExceptionItem, exception_id)
        if not ex:
            raise HTTPException(status_code=404, detail="exception not found")

        if body.mark_resolved and not ex.resolved:
            ex.resolved = True
            s.add(ex)
            s.commit()

        return {"status": "resolved", "exception_id": exception_id}


@app.get("/metrics")
def get_metrics():
    with Session(engine) as s:
        total_txns = s.exec(select(func.count(Transaction.id))).one() or 0
        unresolved = s.exec(
            select(func.count(ExceptionItem.id)).where(ExceptionItem.resolved == False)
        ).one() or 0
        total_amount = s.exec(select(func.coalesce(func.sum(Transaction.amount), 0.0))).one() or 0.0

    return {
        "total_transactions": int(total_txns),
        "total_amount_usd": float(total_amount),
        "unresolved_exceptions": int(unresolved),
    }


@app.get("/")
def root():
    return {"ok": True, "version": app.version}
