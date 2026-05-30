"""
SQLAlchemy ORM models for persisted metric snapshots.
"""

from datetime import datetime, timezone

from sqlalchemy import DateTime, Float, Index, Integer, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class OrderMetric(Base):
    __tablename__ = "order_metrics"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )
    total_orders: Mapped[int] = mapped_column(Integer, nullable=True)
    total_amount: Mapped[float] = mapped_column(Float, nullable=True)
    avg_amount: Mapped[float] = mapped_column(Float, nullable=True)

    __table_args__ = (Index("idx_order_metrics_ts", "timestamp"),)


class CategoryMetric(Base):
    __tablename__ = "category_metrics"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )
    category: Mapped[str] = mapped_column(String(50), nullable=True)
    order_count: Mapped[int] = mapped_column(Integer, nullable=True)
    revenue: Mapped[float] = mapped_column(Float, nullable=True)

    __table_args__ = (Index("idx_cat_metrics_ts_cat", "timestamp", "category"),)


class RegionMetric(Base):
    __tablename__ = "region_metrics"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )
    region: Mapped[str] = mapped_column(String(50), nullable=True)
    order_count: Mapped[int] = mapped_column(Integer, nullable=True)
    revenue: Mapped[float] = mapped_column(Float, nullable=True)

    __table_args__ = (Index("idx_reg_metrics_ts_reg", "timestamp", "region"),)
