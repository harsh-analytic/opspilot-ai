"""Durable LangGraph checkpointer lifecycle (PostgreSQL in prod/Docker, MemorySaver in SQLite tests)."""

import logging
from contextlib import AsyncExitStack
from typing import Any

from langgraph.checkpoint.memory import MemorySaver

from backend.app.core.config import settings

logger = logging.getLogger("opspilot.checkpointer")


class CheckpointerManager:
    def __init__(self) -> None:
        self._stack = AsyncExitStack()
        self.saver: Any = None
        self.backend: str = "memory"

    async def start(self) -> Any:
        if settings.is_postgres:
            from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

            logger.info("Initializing LangGraph AsyncPostgresSaver checkpointer")
            saver = await self._stack.enter_async_context(
                AsyncPostgresSaver.from_conn_string(settings.psycopg_database_url)
            )
            await saver.setup()
            self.saver = saver
            self.backend = "postgres"
        else:
            logger.info("Initializing LangGraph MemorySaver checkpointer (non-Postgres DB)")
            self.saver = MemorySaver()
            self.backend = "memory"
        return self.saver

    async def stop(self) -> None:
        await self._stack.aclose()
        self.saver = None


checkpointer_manager = CheckpointerManager()
