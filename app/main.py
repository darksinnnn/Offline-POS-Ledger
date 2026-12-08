"""FastAPI application entrypoint."""

from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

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
    return application


app = create_app()

