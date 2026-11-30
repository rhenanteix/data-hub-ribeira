from sqlalchemy import String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Territory(Base):
    __tablename__ = "territories"
    __table_args__ = {"schema": "silver"}

    code: Mapped[str] = mapped_column(String(20), primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    uf: Mapped[str] = mapped_column(String(2))
    level: Mapped[str] = mapped_column(String(50))
    parent_code: Mapped[str | None] = mapped_column(String(20), nullable=True)
