"""
Database engine, session factory, and persistence helpers.
"""

import logging
import os
from collections.abc import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from backend.models import Base, CategoryMetric, OrderMetric, RegionMetric

logger = logging.getLogger(__name__)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://analytics:password@postgres:5432/analytics",
)

engine = create_engine(
    DATABASE_URL,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,
    echo=False,
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def init_db() -> None:
    """Create all tables if they don't already exist."""
    Base.metadata.create_all(bind=engine)
    logger.info("Database tables initialised")


def get_db() -> Generator[Session, None, None]:
    """Yield a scoped database session (FastAPI ``Depends`` compatible)."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def save_metrics(db: Session, stats: dict) -> None:
    """Persist a snapshot of the current aggregated metrics.

    Args:
        db: Active SQLAlchemy session.
        stats: Dict with ``global``, ``by_category``, and ``by_region`` keys.
    """
    try:
        global_stats = stats.get("global")
        if global_stats:
            db.add(
                OrderMetric(
                    total_orders=global_stats["total_orders"],
                    total_amount=global_stats["total_amount"],
                    avg_amount=global_stats["avg_amount"],
                )
            )

        for cat in stats.get("by_category", []):
            db.add(
                CategoryMetric(
                    category=cat["category"],
                    order_count=cat["order_count"],
                    revenue=cat["revenue"],
                )
            )

        for reg in stats.get("by_region", []):
            db.add(
                RegionMetric(
                    region=reg["region"],
                    order_count=reg["order_count"],
                    revenue=reg["revenue"],
                )
            )

        db.commit()
        logger.debug("Metrics snapshot persisted")
    except Exception:
        db.rollback()
        logger.exception("Failed to persist metrics")
