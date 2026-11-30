"""HTTP layer. Run with:  uvicorn --factory zerosum.api:create_app"""

import asyncio
import contextlib
import hmac
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated
from uuid import UUID

import httpx
from fastapi import APIRouter, Depends, FastAPI, Header, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest, multiprocess
from psycopg import AsyncConnection
from psycopg import errors as pg_errors
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from psycopg_pool import PoolTimeout as PgPoolTimeout
from starlette.staticfiles import StaticFiles

from . import __version__, demo, holds, metrics, service, tenants, webhooks
from .config import Settings
from .errors import (
    Forbidden,
    IdempotencyKeyMissing,
    LedgerError,
    LockTimeout,
    PoolTimeout,
    StatementTimeout,
    Unauthorized,
)
from .schemas import (
    Account,
    AccountCreate,
    AccountPage,
    ApiKeyCreate,
    ApiKeyCreated,
    Balance,
    DeliveryPage,
    EntryPage,
    Event,
    EventPage,
    Hold,
    HoldCreate,
    HoldPost,
    RaceCreate,
    RaceResult,
    ReconciliationReport,
    ReversalCreate,
    Sink,
    SinkFail,
    SinkRequest,
    TenantCreate,
    TenantCreated,
    Transaction,
    TransactionCreate,
    TransferCreate,
    WebhookDelivery,
    WebhookEndpoint,
    WebhookEndpointCreate,
    WebhookEndpointCreated,
)
from .service import EntryInput

log = logging.getLogger("zerosum")

PROBLEM_JSON = "application/problem+json"
REPLAY_HEADER = "Idempotent-Replayed"


async def get_conn(request: Request) -> AsyncIterator[AsyncConnection]:
    async with request.app.state.pool.connection() as conn:
        yield conn


Conn = Annotated[AsyncConnection, Depends(get_conn)]

# --- authentication ----------------------------------------------------------------------
_api_key = HTTPBearer(
    auto_error=False, scheme_name="ApiKey", description="Tenant API key: `Bearer zs_...`"
)
_admin_token = HTTPBearer(
    auto_error=False, scheme_name="AdminToken", description="Operator token (ADMIN_TOKEN)"
)


async def require_tenant(
    request: Request,
    conn: Conn,
    creds: Annotated[HTTPAuthorizationCredentials | None, Depends(_api_key)],
) -> UUID:
    """Resolve the caller's tenant. Every ledger route depends on this."""
    if creds is None:
        raise Unauthorized("send 'Authorization: Bearer <api key>'")
    tenant_id = await request.app.state.authenticator.tenant_for(conn, creds.credentials)
    if tenant_id is None:
        raise Unauthorized("invalid or revoked API key")
    return tenant_id


def require_admin(
    request: Request,
    creds: Annotated[HTTPAuthorizationCredentials | None, Depends(_admin_token)],
) -> None:
    expected: str | None = request.app.state.settings.admin_token
    if expected is None:
        raise Forbidden("the admin API is disabled (ADMIN_TOKEN is not set)")
    # Constant-time comparison: the admin token is a fixed secret, unlike API keys,
    # which are looked up by hash.
    if creds is None or not hmac.compare_digest(creds.credentials.encode(), expected.encode()):
        raise Unauthorized("send 'Authorization: Bearer <admin token>'")


Tenant = Annotated[UUID, Depends(require_tenant)]

router = APIRouter(dependencies=[Depends(require_tenant)])
admin = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin)])
public = APIRouter()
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
async def create_account(body: AccountCreate, conn: Conn, tenant: Tenant) -> dict:
    return await service.create_account(conn, tenant, **body.model_dump())


@router.get("/accounts", response_model=AccountPage, tags=["accounts"])
async def list_accounts(
    conn: Conn,
    tenant: Tenant,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[UUID | None, Query(description="next_cursor from the last page")] = None,
) -> dict:
    """Your accounts, oldest first."""
    return await service.list_accounts(conn, tenant, limit=limit, after=cursor)


@router.get("/accounts/{account_id}", response_model=Account, tags=["accounts"])
async def get_account(account_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    return await service.get_account(conn, tenant, account_id)


@router.get("/accounts/{account_id}/balance", response_model=Balance, tags=["accounts"])
async def get_balance(
    account_id: UUID,
    conn: Conn,
    tenant: Tenant,
    as_of: Annotated[datetime | None, Query(description="ISO-8601 timestamp")] = None,
) -> dict:
    if as_of is None:
        account = await service.get_account(conn, tenant, account_id)
        return {**account, "account_id": account_id, "as_of": datetime.now().astimezone()}
    return await service.balance_as_of(conn, tenant, account_id, as_of)


@router.get("/accounts/{account_id}/entries", response_model=EntryPage, tags=["accounts"])
async def list_entries(
    account_id: UUID,
    conn: Conn,
    tenant: Tenant,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[int | None, Query(description="next_cursor from the last page")] = None,
) -> dict:
    return await service.list_entries(conn, tenant, account_id, limit=limit, before=cursor)


# --- money movement ----------------------------------------------------------------------
@router.post("/transfers", status_code=201, response_model=Transaction, tags=["transactions"])
async def create_transfer(
    body: TransferCreate,
    response: Response,
    conn: Conn,
    tenant: Tenant,
    idempotency_key: IdempotencyKey = None,
) -> dict:
    """Move `amount` by debiting one account and crediting another."""
    txn, replayed = await service.post_transaction(
        conn,
        tenant,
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
    tenant: Tenant,
    idempotency_key: IdempotencyKey = None,
) -> dict:
    """Post an arbitrary balanced set of entries, e.g. a payment split with a fee."""
    txn, replayed = await service.post_transaction(
        conn,
        tenant,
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
async def get_transaction(transaction_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    return await service.get_transaction(conn, tenant, transaction_id)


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
    tenant: Tenant,
    idempotency_key: IdempotencyKey = None,
    body: ReversalCreate | None = None,
) -> dict:
    body = body or ReversalCreate()
    txn, replayed = await service.reverse_transaction(
        conn,
        tenant,
        transaction_id=transaction_id,
        idempotency_key=_require_key(idempotency_key),
        request_fingerprint=service.fingerprint(
            "reversal", {"transaction_id": str(transaction_id), **body.model_dump(mode="json")}
        ),
        description=body.description,
    )
    _mark_replay(response, replayed)
    return txn


# --- pending transfers (holds) -----------------------------------------------------------
@router.post("/holds", status_code=201, response_model=Hold, tags=["holds"])
async def create_hold(
    body: HoldCreate,
    response: Response,
    conn: Conn,
    tenant: Tenant,
    idempotency_key: IdempotencyKey = None,
) -> dict:
    """Reserve funds: the debit account's *available* balance drops now, nothing moves yet.

    Post it to capture (all or part), void it to release, or let it expire.
    A replay returns the hold's current state.
    """
    hold, replayed = await holds.create_hold(
        conn,
        tenant,
        idempotency_key=_require_key(idempotency_key),
        request_fingerprint=service.fingerprint("hold", body.model_dump(mode="json")),
        **body.model_dump(),
    )
    _mark_replay(response, replayed)
    return hold


@router.get("/holds/{hold_id}", response_model=Hold, tags=["holds"])
async def get_hold(hold_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    return await holds.get_hold(conn, tenant, hold_id)


@router.post("/holds/{hold_id}/post", response_model=Hold, tags=["holds"])
async def post_hold(
    hold_id: UUID,
    response: Response,
    conn: Conn,
    tenant: Tenant,
    idempotency_key: IdempotencyKey = None,
    body: HoldPost | None = None,
) -> dict:
    """Capture a pending hold. Any uncaptured remainder is released."""
    body = body or HoldPost()
    hold, replayed = await holds.post_hold(
        conn,
        tenant,
        hold_id,
        idempotency_key=_require_key(idempotency_key),
        request_fingerprint=service.fingerprint(
            "hold_post", {"hold_id": str(hold_id), **body.model_dump(mode="json")}
        ),
        amount=body.amount,
    )
    _mark_replay(response, replayed)
    return hold


@router.post("/holds/{hold_id}/void", response_model=Hold, tags=["holds"])
async def void_hold(hold_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    """Release a pending hold. Naturally idempotent, so no Idempotency-Key is needed."""
    return await holds.void_hold(conn, tenant, hold_id)


# --- webhooks and events -----------------------------------------------------------------
@router.post(
    "/webhook-endpoints", status_code=201, response_model=WebhookEndpointCreated, tags=["webhooks"]
)
async def create_webhook_endpoint(
    body: WebhookEndpointCreate, request: Request, conn: Conn, tenant: Tenant
) -> dict:
    """Subscribe a URL to events. The signing secret is returned only in this response.

    Each delivery is a POST with the event as JSON and a `Zerosum-Signature` header
    (`t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>`). Delivery is at least once,
    so dedupe on `Zerosum-Event-Id`. Any 2xx counts as delivered. Anything else is retried
    with backoff: 8 attempts over about 9 hours.
    """
    return await webhooks.create_endpoint(
        conn,
        tenant,
        url=body.url,
        event_types=list(body.event_types),
        description=body.description,
        allow_private=request.app.state.settings.webhook_allow_private_urls,
    )


@router.get("/webhook-endpoints", response_model=list[WebhookEndpoint], tags=["webhooks"])
async def list_webhook_endpoints(conn: Conn, tenant: Tenant) -> list[dict]:
    return await webhooks.list_endpoints(conn, tenant)


@router.get("/webhook-endpoints/{endpoint_id}", response_model=WebhookEndpoint, tags=["webhooks"])
async def get_webhook_endpoint(endpoint_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    return await webhooks.get_endpoint(conn, tenant, endpoint_id)


@router.delete("/webhook-endpoints/{endpoint_id}", status_code=204, tags=["webhooks"])
async def disable_webhook_endpoint(endpoint_id: UUID, conn: Conn, tenant: Tenant) -> Response:
    """Stop sending to this endpoint. Undelivered deliveries are marked failed."""
    await webhooks.disable_endpoint(conn, tenant, endpoint_id)
    return Response(status_code=204)


@router.get("/webhook-deliveries", response_model=DeliveryPage, tags=["webhooks"])
async def list_webhook_deliveries(
    conn: Conn,
    tenant: Tenant,
    endpoint_id: UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[UUID | None, Query(description="next_cursor from the last page")] = None,
) -> dict:
    """Newest first."""
    return await webhooks.list_deliveries(
        conn, tenant, endpoint_id=endpoint_id, limit=limit, before=cursor
    )


@router.post(
    "/webhook-deliveries/{delivery_id}/retry", response_model=WebhookDelivery, tags=["webhooks"]
)
async def retry_webhook_delivery(delivery_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    """Send a failed delivery again, starting a fresh round of attempts."""
    return await webhooks.retry_delivery(conn, tenant, delivery_id)


@router.get("/events", response_model=EventPage, tags=["webhooks"])
async def list_events(
    conn: Conn,
    tenant: Tenant,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[UUID | None, Query(description="next_cursor from the last page")] = None,
) -> dict:
    """Every event, oldest first: the feed webhooks deliver, for polling or catching up."""
    return await webhooks.list_events(conn, tenant, limit=limit, after=cursor)


@router.get("/events/{event_id}", response_model=Event, tags=["webhooks"])
async def get_event(event_id: UUID, conn: Conn, tenant: Tenant) -> dict:
    return await webhooks.get_event(conn, tenant, event_id)


# --- admin (operator) API -----------------------------------------------------------------
@admin.post("/tenants", status_code=201, response_model=TenantCreated)
async def create_tenant(body: TenantCreate, conn: Conn) -> dict:
    """Create a tenant and its first API key. The key is shown only in this response."""
    return await tenants.create_tenant(conn, name=body.name)


@admin.post("/tenants/{tenant_id}/api-keys", status_code=201, response_model=ApiKeyCreated)
async def create_api_key(tenant_id: UUID, body: ApiKeyCreate, conn: Conn) -> dict:
    """Issue an additional key, e.g. to rotate: create the new one, deploy, revoke the old."""
    return await tenants.create_api_key(conn, tenant_id, name=body.name)


@admin.delete("/api-keys/{key_id}", status_code=204)
async def revoke_api_key(key_id: UUID, conn: Conn) -> Response:
    await tenants.revoke_api_key(conn, key_id)
    return Response(status_code=204)


@admin.get("/reconciliation", response_model=ReconciliationReport)
async def reconciliation(conn: Conn) -> dict:
    """Cross-tenant check that cached balances match the entry log."""
    return await service.reconcile(conn)


# --- demo console (only mounted when DEMO_ENABLED is set) -------------------------------
CONSOLE_DIR = Path(__file__).parent / "console"
demo_public = APIRouter(tags=["demo"])
demo_tenant = APIRouter(tags=["demo"], dependencies=[Depends(require_tenant)])


@demo_public.get("/", include_in_schema=False)
async def console() -> FileResponse:
    return FileResponse(CONSOLE_DIR / "index.html", headers={"Cache-Control": "no-cache"})


@demo_public.post("/sandbox", status_code=201, response_model=TenantCreated)
async def create_sandbox(request: Request, conn: Conn) -> dict:
    """Get a private sandbox tenant and API key, no sign-up needed. Rate limited per address.

    Behind a reverse proxy, run uvicorn with FORWARDED_ALLOW_IPS set to the proxy's address
    so the client address comes from X-Forwarded-For rather than being the proxy's.
    """
    settings: Settings = request.app.state.settings
    return await demo.create_sandbox_tenant(
        conn,
        client=request.client.host if request.client else "unknown",
        per_client=settings.sandbox_signups_per_client_per_hour,
        total=settings.sandbox_signups_per_hour,
    )


@demo_tenant.post("/demo/race", response_model=RaceResult)
async def race(body: RaceCreate, request: Request, conn: Conn, tenant: Tenant) -> dict:
    """Fire many identical transfers at once and see which ones the ledger lets through.

    With a balance of 100 and attempts of 10, exactly 10 succeed however they interleave.
    Each attempt is an ordinary transfer with its own Idempotency-Key and transaction.
    """
    settings: Settings = request.app.state.settings
    return await demo.run_race(
        request.app.state.pool,
        conn,
        tenant,
        debit_account_id=body.debit_account_id,
        credit_account_id=body.credit_account_id,
        amount=body.amount,
        attempts=body.attempts,
        # Leave half the worker's pool for everyone else's requests.
        concurrency=max(2, settings.pool_max_size // 2),
    )


@demo_tenant.post("/demo/sinks", status_code=201, response_model=Sink)
async def create_sink(request: Request, conn: Conn, tenant: Tenant) -> dict:
    """A throwaway webhook receiver hosted here, to point an endpoint at."""
    return await demo.create_sink(conn, tenant, base_url=str(request.base_url))


@demo_tenant.post("/demo/sinks/{token}/fail", response_model=Sink)
async def fail_sink(
    token: str, body: SinkFail, request: Request, conn: Conn, tenant: Tenant
) -> dict:
    """Make the sink answer 500 to its next `count` requests, to watch retries happen."""
    return await demo.fail_next(conn, tenant, token, body.count, base_url=str(request.base_url))


@demo_tenant.get("/demo/sinks/{token}/requests", response_model=list[SinkRequest])
async def sink_requests(token: str, conn: Conn, tenant: Tenant) -> list[dict]:
    return await demo.sink_requests(conn, tenant, token)


@demo_public.post("/demo/sinks/{token}/receive", include_in_schema=False)
async def sink_receive(token: str, request: Request, conn: Conn) -> Response:
    body = await request.body()
    if len(body) > demo.MAX_SINK_BODY:
        return Response(status_code=413)
    status = await demo.receive(conn, token, dict(request.headers), body.decode(errors="replace"))
    return Response(status_code=status)


# --- unauthenticated operational endpoints (keep /metrics off the public internet) --------
@public.get("/healthz", tags=["operations"])
async def healthz(conn: Conn) -> dict:
    await conn.execute("SELECT 1")
    return {"status": "ok"}


@public.get("/metrics", include_in_schema=False)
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
    return JSONResponse(
        exc.to_problem(), status_code=exc.status, headers=exc.headers, media_type=PROBLEM_JSON
    )


async def _db_timeout(request: Request, exc: Exception) -> JSONResponse:
    """Timeouts abort the whole database transaction, so the request had no effect."""
    retry = "nothing was written; retry with the same Idempotency-Key"
    if isinstance(exc, pg_errors.LockNotAvailable):
        error: LedgerError = LockTimeout(f"an account involved is busy; {retry}")
    elif isinstance(exc, pg_errors.QueryCanceled):
        error = StatementTimeout(f"the database took too long; {retry}")
    else:
        error = PoolTimeout(f"the service is saturated; {retry}")
    return await _ledger_error(request, error)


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


async def _sweep_expired_holds(pool: AsyncConnectionPool, interval_s: float) -> None:
    """Runs in every API worker; SKIP LOCKED keeps concurrent sweepers out of each
    other's way, so no leader election is needed."""
    batch = 500
    while True:
        try:
            async with pool.connection() as conn:
                while await holds.expire_due(conn, batch_size=batch) == batch:
                    pass  # a full batch means there may be more; keep going
        except Exception:
            log.exception("hold expiry sweep failed; retrying next interval")
        await asyncio.sleep(interval_s)


async def _warn_if_privileged(pool: AsyncConnectionPool) -> None:
    """The guarantees in DESIGN.md §13 assume the API can't switch triggers off. Say so
    loudly if it's connected as a superuser or as the owner of the ledger tables."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT r.rolsuper AS superuser,
                   pg_has_role(current_user, c.relowner, 'MEMBER') AS owner
              FROM pg_roles r, pg_class c
             WHERE r.rolname = current_user AND c.oid = 'entries'::regclass
            """
        )
        row = await cur.fetchone()
    if row["superuser"] or row["owner"]:
        log.warning(
            "connected to Postgres as %s, which %s; it can bypass the ledger's append-only "
            "triggers. Connect as a member of zerosum_app instead (see APP_DB_USER).",
            conn.info.user,
            "is a superuser" if row["superuser"] else "owns the ledger tables",
        )


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        pool = AsyncConnectionPool(
            settings.database_url,
            min_size=settings.pool_min_size,
            max_size=settings.pool_max_size,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                # lock / statement / idle-in-transaction timeouts, set at connect time.
                "options": settings.connection_options,
            },
            timeout=settings.pool_timeout_s,
            open=False,
            name="zerosum",
        )
        await pool.open(wait=True, timeout=15)
        await _warn_if_privileged(pool)
        app.state.pool = pool
        app.state.settings = settings
        app.state.authenticator = tenants.ApiKeyAuthenticator(settings.api_key_cache_ttl_s)
        # trust_env=False: no proxy settings or .netrc credentials leak into deliveries.
        app.state.webhook_client = httpx.AsyncClient(
            limits=httpx.Limits(max_connections=50), trust_env=False
        )
        background = []
        if settings.hold_sweep_interval_s > 0:
            background.append(
                asyncio.create_task(_sweep_expired_holds(pool, settings.hold_sweep_interval_s))
            )
        if settings.webhook_dispatch_interval_s > 0:
            background.append(
                asyncio.create_task(
                    webhooks.run_dispatcher(
                        pool,
                        app.state.webhook_client,
                        interval_s=settings.webhook_dispatch_interval_s,
                        allow_private=settings.webhook_allow_private_urls,
                        timeout_s=settings.webhook_timeout_s,
                    )
                )
            )
        try:
            yield
        finally:
            for task in background:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            await app.state.webhook_client.aclose()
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
    for exc_type in (pg_errors.LockNotAvailable, pg_errors.QueryCanceled, PgPoolTimeout):
        app.add_exception_handler(exc_type, _db_timeout)
    app.include_router(router)
    app.include_router(admin)
    app.include_router(public)
    if settings.demo_enabled:
        app.include_router(demo_public)
        app.include_router(demo_tenant)
        app.mount("/console", StaticFiles(directory=CONSOLE_DIR), name="console")
    return app
