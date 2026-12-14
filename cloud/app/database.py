"""Application database engine/session.

Declarative metadata is defined separately so model imports do not require
runtime settings or initialize an engine.
"""
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from .config import settings
from .db_base import Base

engine = create_async_engine(settings.DATABASE_URL, echo=False, pool_pre_ping=True)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


async def get_db():
    async with SessionLocal() as session:
        yield session
