"""Example SQLAlchemy models (``data_base_model=examples.sql_models``)."""

from __future__ import annotations

import datetime as dt

from sqlalchemy import Boolean, DateTime, Integer, String, func, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class DemoUser(Base):
    __tablename__ = "demo_user"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    # The attribute name (used in the YAML) may differ from the column name.
    fullname: Mapped[str | None] = mapped_column("full_name", String(64))
    age: Mapped[int | None] = mapped_column(Integer)
    idcode: Mapped[str | None] = mapped_column("id_code", String(32))
    name: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[dt.datetime] = mapped_column(DateTime, server_default=func.now())
    # For incremental sync (incremental.column) and soft deletes (delete_when).
    updated_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime, server_default=func.now(), onupdate=func.now(), index=True
    )
    is_deleted: Mapped[bool] = mapped_column(Boolean, server_default=text("0"), default=False)
