import logging
import re
import time
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from backend.app.api.routes import router as api_router
from backend.app.core.config import settings
from backend.app.db.database import init_db, test_database_connection
from backend.app.graph.checkpointer import checkpointer_manager
from backend.app.graph.workflow import build_opspilot_graph
from backend.app.services.worker import worker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("opspilot")

_REQUEST_ID_PATTERN = re.compile(r"^[A-Za-z0-9-]{1,64}$")
APP_VERSION = "1.0.0"


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    saver = await checkpointer_manager.start()
    graph = build_opspilot_graph(checkpointer=saver)
    app.state.graph = graph
    if settings.worker_enabled:
        worker.start(graph)
    try:
        yield
    finally:
        await worker.stop()
        await checkpointer_manager.stop()


app = FastAPI(
    title="OpsPilot API",
    description="Autonomous Incident & PR Triage Agent powered by LangGraph",
    version=APP_VERSION,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "X-Request-ID", "X-Hub-Signature-256", "X-Idempotency-Key", "X-GitHub-Delivery"],
    expose_headers=["X-Request-ID"],
)


@app.middleware("http")
async def request_context_middleware(request: Request, call_next):
    incoming_id = request.headers.get("X-Request-ID", "")
    request_id = incoming_id if _REQUEST_ID_PATTERN.match(incoming_id) else uuid4().hex
    request.state.request_id = request_id
    started = time.perf_counter()

    try:
        response = await call_next(request)
    except Exception:
        elapsed_ms = (time.perf_counter() - started) * 1000
        logger.exception("method=%s path=%s status=500 duration_ms=%.2f request_id=%s", request.method, request.url.path, elapsed_ms, request_id)
        response = JSONResponse(
            status_code=500,
            content={"detail": "Internal server error", "request_id": request_id},
        )
    else:
        elapsed_ms = (time.perf_counter() - started) * 1000
        if not request.url.path.endswith("/stream"):
            logger.info("method=%s path=%s status=%d duration_ms=%.2f request_id=%s", request.method, request.url.path, response.status_code, elapsed_ms, request_id)

    response.headers["X-Request-ID"] = request_id
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):
    request_id = getattr(request.state, "request_id", uuid4().hex)
    logger.exception("unhandled_exception request_id=%s", request_id, exc_info=exc)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error", "request_id": request_id},
    )


app.include_router(api_router)


@app.get("/health")
async def health_check():
    try:
        await test_database_connection()
        db_ok = True
    except Exception:
        logger.warning("database_health_check_failed")
        db_ok = False

    payload = {
        "status": "ok" if db_ok else "degraded",
        "service": "opspilot-api",
        "version": APP_VERSION,
        "database": "ok" if db_ok else "unavailable",
        "checkpointer": checkpointer_manager.backend,
        "worker_running": worker.running,
        "llm_provider": settings.active_llm_provider,
        "model": settings.groq_model if settings.active_llm_provider == "groq" else "mock-deterministic-v1",
    }
    return JSONResponse(status_code=200 if db_ok else 503, content=payload)
