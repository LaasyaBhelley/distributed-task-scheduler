import uuid

from sqlalchemy import Column, Integer, String, Text, DateTime, JSON, UUID
from sqlalchemy.dialects.postgresql import JSONB, ARRAY, UUID as PG_UUID
from sqlalchemy.sql import func

from .database import Base


class Job(Base):

    __tablename__ = "jobs"

    id = Column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4
    )

    task_name = Column(
        String,
        nullable=False
    )

    args = Column(
        JSON().with_variant(JSONB, "postgresql"),
        nullable=False,
        default=dict
    )

    status = Column(
        String,
        nullable=False,
        default="queued"
    )

    priority = Column(
        Integer,
        nullable=False,
        default=0
    )

    retry_count = Column(
        Integer,
        nullable=False,
        default=0
    )

    max_retries = Column(
        Integer,
        nullable=False,
        default=3
    )

    next_attempt_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False
    )

    # Worker currently processing this job
    worker_id = Column(
        String,
        nullable=True
    )

    # Last heartbeat from worker
    last_heartbeat = Column(
        DateTime(timezone=True),
        nullable=True
    )

    # List of job IDs this job depends on
    depends_on = Column(
        JSON().with_variant(ARRAY(PG_UUID(as_uuid=True)), "postgresql"),
        nullable=False,
        default=list
    )

    created_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False
    )

    started_at = Column(
        DateTime(timezone=True),
        nullable=True
    )

    finished_at = Column(
        DateTime(timezone=True),
        nullable=True
    )

    error_message = Column(
        Text,
        nullable=True
    )