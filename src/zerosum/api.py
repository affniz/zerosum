"""HTTP layer. Run with:  uvicorn --factory zerosum.api:create_app"""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, FastAPI, Header, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest, multiprocess
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from . import __version__, metrics, service
from .config import Settings
from .errors import IdempotencyKeyMissing, LedgerError
from .schemas import (
    Account,
    AccountCreate,
    Balance,
    EntryPage,
    ReconciliationReport,
    ReversalCreate,
    Transaction,
    TransactionCreate,
    TransferCreate,
)
from .service import EntryInput

PROBLEM_JSON = "application/problem+json"
REPLAY_HEADER = "Idempotent-Replayed"

router = APIRouter()


async def get_conn(request: Request) -> AsyncIterator[AsyncConnection]:
    async with request.app.state.pool.connection() as conn:
        yield conn


Conn = Annotated[AsyncConnection, Depends(get_conn)]
IdempotencyKey = Annotated[
    str | None,
    Header(
        max_length=255,
        description="Required on writes. Retrying with the same key never moves money twice.",
    ),
]


def _require_key(key: str | None) -> str:
    if not key:
        raise IdempotencyKeyMissing("send an Idempotency-Key header (e.g. a UUID) on writes")
    return key


def _mark_replay(response: Response, replayed: bool) -> None:
    if replayed:
        response.headers[REPLAY_HEADER] = "true"


# --- accounts ----------------------------------------------------------------------------
@router.post("/accounts", status_code=201, response_model=Account, tags=["accounts"])
async def create_account(body: AccountCreate, conn: Conn) -> dict:
    return await service.create_account(conn, **body.model_dump())


@router.get("/accounts/{account_id}", response_model=Account, tags=["accounts"])
async def get_account(account_id: UUID, conn: Conn) -> dict:
    return await service.get_account(conn, account_id)


@router.get("/accounts/{account_id}/balance", response_model=Balance, tags=["accounts"])
async def get_balance(
    account_id: UUID,
    conn: Conn,
    as_of: Annotated[datetime | None, Query(description="ISO-8601 timestamp")] = None,
) -> dict:
    if as_of is None:
        account = await service.get_account(conn, account_id)
        return {**account, "account_id": account_id, "as_of": datetime.now().astimezone()}
    return await service.balance_as_of(conn, account_id, as_of)


@router.get("/accounts/{account_id}/entries", response_model=EntryPage, tags=["accounts"])
async def list_entries(
    account_id: UUID,
    conn: Conn,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[int | None, Query(description="next_cursor from the last page")] = None,
) -> dict:
    return await service.list_entries(conn, account_id, limit=limit, before=cursor)


# --- money movement ----------------------------------------------------------------------
@router.post("/transfers", status_code=201, response_model=Transaction, tags=["transactions"])
async def create_transfer(
    body: TransferCreate, response: Response, conn: Conn, idempotency_key: IdempotencyKey = None
) -> dict:
    """Move `amount` by debiting one account and crediting another."""
    txn, replayed = await service.post_transaction(
        conn,
        idempotency_key=_require_key(idempotency_key),
        request_fingerprint=service.fingerprint("transfer", body.model_dump(mode="json")),
        entries=[
            EntryInput(body.debit_account_id, "debit", body.amount, body.currency),
            EntryInput(body.credit_account_id, "credit", body.amount, body.currency),
        ],
        description=body.description,
        metadata=body.metadata,
    )
    _mark_replay(response, replayed)
    return txn


@router.post("/transactions", status_code=201, response_model=Transaction, tags=["transactions"])
async def create_transaction(
    body: TransactionCreate,
    response: Response,
    conn: Conn,
    idempotency_key: IdempotencyKey = None,
) -> dict:
    """Post an arbitrary balanced set of entries, e.g. a payment split with a fee."""
    txn, replayed = await service.post_transaction(
        conn,
        idempotency_key=_require_key(idempotency_key),
        request_fingerprint=service.fingerprint("transaction", body.model_dump(mode="json")),
        entries=[
            EntryInput(e.account_id, e.direction, e.amount, body.currency) for e in body.entries
        ],
        description=body.description,
        metadata=body.metadata,
    )
    _mark_replay(response, replayed)
    return txn


@router.get("/transactions/{transaction_id}", response_model=Transaction, tags=["transactions"])
async def get_transaction(transaction_id: UUID, conn: Conn) -> dict:
    return await service.get_transaction(conn, transaction_id)


@router.post(
    "/transactions/{transaction_id}/reversal",
    status_code=201,
    response_model=Transaction,
    tags=["transactions"],
)
async def reverse_transaction(
    transaction_id: UUID,
    response: Response,
    conn: Conn,
    idempotency_key: IdempotencyKey = None,
    body: ReversalCreate | None = None,
) -> dict:
    body = body or ReversalCreate()
    txn, replayed = await service.reverse_transaction(
        conn,
        transaction_id=transaction_id,
        idempotency_key=_require_key(idempotency_key),
        request_fingerprint=service.fingerprint(
            "reversal", {"transaction_id": str(transaction_id), **body.model_dump(mode="json")}
        ),
        description=body.description,
    )
    _mark_replay(response, replayed)
    return txn


# --- operations --------------------------------------------------------------------------
@router.get("/reconciliation", response_model=ReconciliationReport, tags=["operations"])
async def reconciliation(conn: Conn) -> dict:
    return await service.reconcile(conn)


@router.get("/healthz", tags=["operations"])
async def healthz(conn: Conn) -> dict:
    await conn.execute("SELECT 1")
    return {"status": "ok"}


@router.get("/metrics", include_in_schema=False)
async def prometheus_metrics() -> Response:
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        # Several uvicorn workers: aggregate every worker's samples, not just this one's.
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# --- wiring ------------------------------------------------------------------------------
async def _ledger_error(_: Request, exc: LedgerError) -> JSONResponse:
    metrics.REJECTIONS.labels(exc.code).inc()
    return JSONResponse(exc.to_problem(), status_code=exc.status, media_type=PROBLEM_JSON)


async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
    metrics.REJECTIONS.labels("validation_error").inc()
    return JSONResponse(
        {
            "type": "/errors/validation-error",
            "title": "Request validation failed",
            "status": 422,
            "code": "validation_error",
            "detail": "the request body or parameters are invalid",
            "errors": jsonable_encoder(exc.errors()),
        },
        status_code=422,
        media_type=PROBLEM_JSON,
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        pool = AsyncConnectionPool(
            settings.database_url,
            min_size=settings.pool_min_size,
            max_size=settings.pool_max_size,
            kwargs={"autocommit": True, "row_factory": dict_row},
            open=False,
            name="zerosum",
        )
        await pool.open(wait=True, timeout=15)
        app.state.pool = pool
        try:
            yield
        finally:
            await pool.close()

    app = FastAPI(
        title="zerosum",
        version=__version__,
        description="Double-entry ledger with idempotent, concurrency-safe money movement.",
        lifespan=lifespan,
    )
    app.add_middleware(metrics.MetricsMiddleware)
    app.add_exception_handler(LedgerError, _ledger_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.include_router(router)
    return app
