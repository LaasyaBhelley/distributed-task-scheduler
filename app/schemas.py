from uuid import UUID
from datetime import datetime

from pydantic import BaseModel, Field


# --------------------------------------------------
# Single Job Create
# --------------------------------------------------

class JobCreate(BaseModel):

    task_name: str

    args: dict = Field(default_factory=dict)

    priority: int = 0

    max_retries: int = 3

    depends_on: list[UUID] = Field(default_factory=list)


# --------------------------------------------------
# Batch Job Create
# --------------------------------------------------

class BatchJobCreate(BaseModel):

    jobs: list[JobCreate]


# --------------------------------------------------
# Update Dependencies
# --------------------------------------------------

class DependencyUpdate(BaseModel):

    depends_on: list[UUID] = Field(default_factory=list)


# --------------------------------------------------
# Job Response
# --------------------------------------------------

class JobResponse(BaseModel):

    id: UUID

    status: str

    depends_on: list[UUID] = Field(default_factory=list)

    class Config:
        from_attributes = True


# --------------------------------------------------
# Batch Response
# --------------------------------------------------

class BatchJobResponse(BaseModel):

    jobs: list[JobResponse]

    class Config:
        from_attributes = True


# --------------------------------------------------
# Job Status
# --------------------------------------------------

class JobStatus(BaseModel):

    id: UUID

    task_name: str

    status: str

    retry_count: int

    priority: int

    max_retries: int

    depends_on: list[UUID] = Field(default_factory=list)

    created_at: datetime

    started_at: datetime | None

    finished_at: datetime | None

    error_message: str | None

    class Config:
        from_attributes = True