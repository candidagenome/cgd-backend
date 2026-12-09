import os

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from cgd.core.settings import settings

engine = create_engine(
    settings.database_url,
    pool_pre_ping=True,
    pool_size=10,
    max_overflow=20,
    pool_timeout=60,
)

SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)

if os.getenv("CGD_POOL_DEBUG"):
    from cgd.db import pool_debug
    pool_debug.install(engine)
