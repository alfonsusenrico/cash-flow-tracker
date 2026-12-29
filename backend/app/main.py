from contextlib import asynccontextmanager
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.sessions import SessionMiddleware

from app.core.config import settings
from app.core.log_setup import configure_logging
from app.db.pool import close_db_pool, db_conn, open_db_pool
from app.errors import ErrorCode, error_detail
from app.i18n import current_language
from app.i18n.resolve import close_request, open_request
from app.routers.accounts import router as accounts_router
from app.routers.auth import router as auth_router
from app.routers.capture import router as capture_router
from app.routers.categories import router as categories_router
from app.routers.credit import router as credit_router
from app.routers.classification import router as classification_router
from app.routers.dashboard import router as dashboard_router
from app.routers.devices import router as devices_router
from app.routers.goals import router as goals_router
from app.routers.habits import router as habits_router
from app.routers.ingest import router as ingest_router
from app.routers.movements import router as movements_router
from app.routers.investment_topups import router as investment_topups_router
from app.routers.obligations import router as obligations_router
from app.routers.pulse import router as pulse_router
from app.routers.recurring import router as recurring_router
from app.routers.reports import router as reports_router
from app.routers.history_suggestions import router as history_suggestions_router
from app.routers.review import router as review_router
from app.routers.salary import router as salary_router
from app.routers.split_bills import router as split_bills_router
from app.routers.tags import router as tags_router
from app.services.bill_reading import READING_TIMEOUT
from app.services.plan_occurrences import link_requested_plans, process_due_plan_links, set_plan_link_waker
from app.services.review_undo import sweep_expired as sweep_review_actions
from app.services.split_bill_photos import sweep_photos
from app.services.salary_receipts import process_sources as process_salary_sources
from app.routers.transactions import router as transactions_router

_SAFE_METHODS = {"GET", "HEAD", "OPTIONS", "TRACE"}
_CSRF_EXEMPT_PATHS = {"/api/auth/login", "/api/auth/register", "/api/health"}


def _origin_from_value(value: str | None) -> str | None:
    if not value:
        return None
    parsed = urlsplit(value.strip())
    if not parsed.scheme or not parsed.netloc:
        return None
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}".rstrip("/")


def _request_origin(request: Request) -> str | None:
    origin = _origin_from_value(request.headers.get("origin"))
    if origin:
        return origin
    return _origin_from_value(request.headers.get("referer"))


def _allowed_origins(request: Request) -> set[str]:
    configured = {origin for raw in settings.app_origins if (origin := _origin_from_value(raw))}
    if configured:
        return configured

    host = request.headers.get("host", "").lower()
    if not host:
        return set()
    scheme = request.headers.get("x-forwarded-proto") or request.url.scheme
    return {f"{scheme.lower()}://{host}".rstrip("/")}


def _requires_csrf_origin_check(request: Request) -> bool:
    path = request.url.path
    if request.method.upper() in _SAFE_METHODS or path in _CSRF_EXEMPT_PATHS:
        return False
    # If request has Bearer token, it's an API request, not cookie-based CSRF vulnerable
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        return False
    return bool(request.cookies.get("ledger_session"))


import asyncio
import logging
import httpx2 as httpx
from app.services.market_data import sync_all_tracked_prices
from app.services.movement_pairing import repair_unpaired_movements
from app.services.notification_processing import notification_worker, reclassify_review_noise
from app.services.openai_notification_provider import OpenAINotificationProvider, configuration_error, dry_run_configuration_error

logger = logging.getLogger("api")


async def _daily_price_sync_loop():
    await asyncio.sleep(10)
    while True:
        try:
            with db_conn() as conn:
                res = await sync_all_tracked_prices(conn)
                logger.info(f"Daily price sync completed: {res}")
        except asyncio.CancelledError:
            break
        except Exception:
            logger.warning("Daily price sync unavailable")
        try:
            await asyncio.sleep(86400)
        except asyncio.CancelledError:
            break


async def _ledger_matching_loop():
    """Salary detection, the review undo sweep and plan auto-linking, one bounded page at a time."""
    await asyncio.sleep(15)
    salary_cursor = None
    plan_cursor = None
    while True:
        try:
            salary_cursor = await asyncio.to_thread(process_salary_sources, salary_cursor)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Salary detection unavailable: %s", type(exc).__name__)
            salary_cursor = None
        try:
            # Undo snapshots hold personal data only until their token expires (redesign-review-triage D17).
            await asyncio.to_thread(sweep_review_actions)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Review undo sweep unavailable: %s", type(exc).__name__)
        try:
            await asyncio.to_thread(sweep_photos)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Split bill photo sweep unavailable: %s", type(exc).__name__)
        if settings.plan_auto_link_enabled:
            try:
                plan_cursor = await asyncio.to_thread(process_due_plan_links, plan_cursor)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Plan auto-linking unavailable: %s", type(exc).__name__)
                plan_cursor = None
        try:
            await asyncio.sleep(5 if salary_cursor or plan_cursor else 60)
        except asyncio.CancelledError:
            break


async def _plan_link_request_loop():
    """Check an owner's due plans soon after a recording, without delaying the recording itself."""
    loop = asyncio.get_running_loop()
    wake = asyncio.Event()
    set_plan_link_waker(lambda: loop.call_soon_threadsafe(wake.set))
    try:
        while True:
            await wake.wait()
            wake.clear()
            try:
                await asyncio.to_thread(link_requested_plans)
            except Exception as exc:
                logger.warning("Plan auto-linking unavailable: %s", type(exc).__name__)
    except asyncio.CancelledError:
        pass
    finally:
        set_plan_link_waker(None)


async def _movement_repair_loop():
    # The first pass waits one interval: legs recorded just before a restart were paired immediately.
    while True:
        try:
            await asyncio.sleep(settings.movement_repair_interval_seconds)
        except asyncio.CancelledError:
            break
        try:
            counts = await asyncio.to_thread(repair_unpaired_movements)
            if any(counts.values()):
                logger.info("Movement re-pairing: %s", counts)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Movement re-pairing unavailable: %s", type(exc).__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    open_db_pool()
    try:
        reclassify_review_noise()
    except Exception as exc:
        # The review queue keeps its items until the next start; ingestion is unaffected.
        logger.warning("Review noise reclassification failed: %s", type(exc).__name__)
    if settings.trusted_proxy_configuration_error:
        logger.warning("TRUSTED_PROXY_CIDRS invalid; no proxy is trusted and all visitors share one rate limit")
    tasks = []
    provider_client = None
    provider = None
    if configuration_error(settings) is None or dry_run_configuration_error(settings) is None:
        provider_client = httpx.AsyncClient(
            follow_redirects=False, trust_env=False,
            limits=httpx.Limits(max_connections=1, max_keepalive_connections=1),
        )
        provider = OpenAINotificationProvider(
            provider_client, api_key=settings.openai_api_key,
            model=settings.notification_ai_model,
            reasoning_effort=settings.notification_ai_reasoning_effort,
            capture_reasoning_effort=settings.capture_ai_reasoning_effort,
            timeout=settings.notification_ai_timeout,
        )
    app.state.notification_provider = provider
    # Its own connection and usage counter, so a slow photo read never holds up a notification.
    reader_client = None
    app.state.bill_reader = None
    if configuration_error(settings) is None:
        reader_client = httpx.AsyncClient(follow_redirects=False, trust_env=False)
        app.state.bill_reader = OpenAINotificationProvider(
            reader_client, api_key=settings.openai_api_key,
            model=settings.notification_ai_model,
            reasoning_effort=settings.notification_ai_reasoning_effort,
            timeout=READING_TIMEOUT,
        )
    worker_provider = provider if configuration_error(settings) is None else None
    dry_run_only = (
        settings.app_env == "development"
        and settings.notification_ai_dry_run_enabled
        and not settings.notification_ai_enabled
    )
    if not settings.background_jobs_enabled:
        logger.warning("Background jobs disabled; queued notifications wait until they are enabled")
    elif not dry_run_only:
        tasks.append(asyncio.create_task(_daily_price_sync_loop()))
        tasks.append(asyncio.create_task(_ledger_matching_loop()))
        if settings.plan_auto_link_enabled:
            tasks.append(asyncio.create_task(_plan_link_request_loop()))
        tasks.append(asyncio.create_task(notification_worker(worker_provider)))
        if settings.movement_pairing_configuration_error:
            logger.warning("Movement pairing configuration invalid; fee tolerance and re-pairing are disabled")
        else:
            tasks.append(asyncio.create_task(_movement_repair_loop()))
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if provider_client:
            await provider_client.aclose()
        if reader_client:
            await reader_client.aclose()
        close_db_pool()


app = FastAPI(title="Cash Flow Tracker API", version="2.0.0", lifespan=lifespan)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.app_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# CSRF protection for cookie writes
@app.middleware("http")
async def csrf_middleware(request: Request, call_next):
    if _requires_csrf_origin_check(request):
        origin = _request_origin(request)
        if not origin or origin not in _allowed_origins(request):
            return JSONResponse(status_code=403, content={"ok": False, "detail": error_detail(ErrorCode.INVALID_REQUEST_ORIGIN)})
    return await call_next(request)


# Session cookie middleware
app.add_middleware(
    SessionMiddleware,
    secret_key=settings.session_secret,
    session_cookie="ledger_session",
    same_site="lax",
    https_only=settings.cookie_secure,
)


# Server text language (localize-server-text D1). Added last, so it wraps every other middleware: the holder
# exists before CSRF and authentication run, and every JSON response states the language it was written in.
@app.middleware("http")
async def server_text_language_middleware(request: Request, call_next):
    token = open_request(request.headers)
    try:
        response = await call_next(request)
        if response.headers.get("content-type", "").startswith("application/json"):
            response.headers["Content-Language"] = current_language()
        return response
    finally:
        close_request(token)


@app.get("/api/health")
@app.get("/health")
def healthcheck():
    return {"ok": True, "status": "healthy", "service": "cash-flow-tracker-api"}


# Mount domain routers (supporting /api/path, /v1/path, and direct /path)
for prefix in ("", "/api", "/v1"):
    app.include_router(auth_router, prefix=f"{prefix}/auth")
    app.include_router(auth_router, prefix=prefix)
    app.include_router(accounts_router, prefix=f"{prefix}/accounts")
    app.include_router(categories_router, prefix=f"{prefix}/categories")
    app.include_router(transactions_router, prefix=f"{prefix}/transactions")
    app.include_router(tags_router, prefix=f"{prefix}/tags")
    app.include_router(split_bills_router, prefix=prefix)
    app.include_router(credit_router, prefix=prefix)
    app.include_router(movements_router, prefix=prefix)
    app.include_router(investment_topups_router, prefix=f"{prefix}/investment-topups")
    app.include_router(goals_router, prefix=f"{prefix}/goals")
    app.include_router(habits_router, prefix=f"{prefix}/habits")
    app.include_router(obligations_router, prefix=f"{prefix}/obligations")
    app.include_router(recurring_router, prefix=f"{prefix}/recurring")
    app.include_router(dashboard_router, prefix=f"{prefix}/dashboard")
    app.include_router(ingest_router, prefix=f"{prefix}/ingest")
    app.include_router(pulse_router, prefix=prefix)
    app.include_router(review_router, prefix=prefix)
    app.include_router(salary_router, prefix=f"{prefix}/salary")
    app.include_router(history_suggestions_router, prefix=prefix)
    app.include_router(capture_router, prefix=prefix)
    app.include_router(devices_router, prefix=prefix)
    app.include_router(reports_router, prefix=prefix)
    app.include_router(classification_router, prefix=prefix)


_FRAMEWORK_CODES = {404: ErrorCode.NOT_FOUND, 405: ErrorCode.METHOD_NOT_ALLOWED}


@app.exception_handler(StarletteHTTPException)
def http_exc_handler(_, exc: StarletteHTTPException):
    detail = exc.detail
    if not isinstance(detail, dict) and exc.status_code in _FRAMEWORK_CODES:
        # Starlette's own errors (an unknown route, a wrong method) keep the one error shape (D4).
        detail = error_detail(_FRAMEWORK_CODES[exc.status_code])
    return JSONResponse(
        status_code=exc.status_code,
        content={"ok": False, "detail": detail},
        headers=exc.headers,
    )
