"""SQLAlchemy models mirroring schema.sql, plus a session helper.

Run schema.sql once against your Postgres instance to create tables
(see README). These models are used by the pipeline for inserts/queries.
"""
import os
from datetime import datetime

from sqlalchemy import (
    create_engine, Column, BigInteger, String, Numeric, DateTime, ForeignKey
)
from sqlalchemy.orm import declarative_base, sessionmaker

Base = declarative_base()


class Transaction(Base):
    __tablename__ = "transactions"

    id = Column(BigInteger, primary_key=True)
    transaction_id = Column(String, nullable=False)
    merchant_id = Column(String, nullable=False)
    timestamp = Column(DateTime, nullable=False)
    amount = Column(Numeric(14, 2), nullable=False)
    currency = Column(String, nullable=False)
    customer_id = Column(String)
    payment_method = Column(String)
    status = Column(String)
    source_file = Column(String, nullable=False)
    ingested_at = Column(DateTime, default=datetime.utcnow)


class FlaggedTransaction(Base):
    __tablename__ = "flagged_transactions"

    id = Column(BigInteger, primary_key=True)
    transaction_fk = Column(BigInteger, ForeignKey("transactions.id"), nullable=False)
    merchant_id = Column(String, nullable=False)
    reason_code = Column(String, nullable=False)
    detail = Column(String)
    confidence = Column(Numeric(4, 3), nullable=False)
    detected_at = Column(DateTime, default=datetime.utcnow)
    review_status = Column(String, default="pending")
    reviewed_by = Column(String)
    reviewed_at = Column(DateTime)


class QuarantinedFile(Base):
    __tablename__ = "quarantined_files"

    id = Column(BigInteger, primary_key=True)
    merchant_id = Column(String, nullable=False)
    file_path = Column(String, nullable=False)
    error_detail = Column(String, nullable=False)
    quarantined_at = Column(DateTime, default=datetime.utcnow)


def get_engine():
    db_url = os.getenv(
        "DATABASE_URL",
        "postgresql+psycopg2://postgres:postgres@localhost:5432/txn_validator",
    )
    return create_engine(db_url, future=True)


def get_session():
    engine = get_engine()
    Session = sessionmaker(bind=engine, future=True)
    return Session()
