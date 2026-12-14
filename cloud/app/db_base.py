"""Shared SQLAlchemy declarative base.

Kept separate from database engine/settings initialization so model metadata can
be imported by migrations, schema tests, and tooling without requiring runtime
DATABASE_URL / SECRET_KEY configuration.
"""
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass
