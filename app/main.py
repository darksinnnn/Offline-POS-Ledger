"""FastAPI application entrypoint."""

from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Request, Response

from app.api.routes.admin import router as admin_router
from app.api.routes.events import router as events_router
from app.api.routes.giftcards import router as giftcards_router
from app.api.routes.health import router as health_router
from app.api.routes.loyalty import router as loyalty_router
from app.api.routes.stores import router as stores_router
from app.core.config import Settings, get_settings
from app.core.database import create_db_engine, create_session_factory
from app.core.logging import configure_logging, get_logger


def create_app(settings: Settings | None = None) -> FastAPI:
    """Construct the FastAPI application with validated runtime settings and DB pool."""
    resolved_settings = settings or get_settings()
    configure_logging(level=resolved_settings.log_level, replica_id=resolved_settings.replica_id)

    engine = create_db_engine(resolved_settings)
    session_factory = create_session_factory(engine)
    logger = get_logger(__name__)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        logger.info("Application starting", extra={"deployment_profile": resolved_settings.deployment_profile})
        try:
            yield
        finally:
            engine.dispose()
            logger.info("Application stopped")

    application = FastAPI(
        title=resolved_settings.app_name,
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.state.engine = engine
    application.state.session_factory = session_factory

    @application.middleware("http")
    async def add_replica_header(request: Request, call_next) -> Response:  # type: ignore[no-untyped-def]
        response: Response = await call_next(request)
        response.headers["X-Replica-Id"] = resolved_settings.replica_id
        return response

    application.include_router(health_router)
    application.include_router(events_router)
    application.include_router(stores_router)
    application.include_router(giftcards_router)
    application.include_router(loyalty_router)
    application.include_router(admin_router)
    return application


app = create_app()

