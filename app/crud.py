import uuid
from uuid import UUID

from sqlalchemy.orm import Session

from .models import Job
from .schemas import JobCreate


def get_job(db: Session, job_id: UUID):
    return db.query(Job).filter(Job.id == job_id).first()


def get_all_jobs(db: Session, limit: int = 500, offset: int = 0):
    return db.query(Job).order_by(Job.created_at.desc()).offset(offset).limit(limit).all()


def dependency_exists(db: Session, dependency_id: UUID):
    return db.query(Job).filter(Job.id == dependency_id).first()


def get_dependencies(db: Session, job_id: UUID):
    job = get_job(db, job_id)
    if job is None:
        return []
    return job.depends_on or []


def detect_cycle(db: Session, new_job_id: UUID | None, depends_on: list[UUID]) -> bool:
    """
    Detects if adding a job with the given dependencies creates a cycle in the DAG.
    """
    visited = set()
    rec_stack = set()
    if new_job_id:
        rec_stack.add(str(new_job_id))

    def dfs(current_id_str: str) -> bool:
        if current_id_str in rec_stack:
            return True
        if current_id_str in visited:
            return False

        visited.add(current_id_str)
        rec_stack.add(current_id_str)

        try:
            current_uuid = UUID(current_id_str)
        except Exception:
            rec_stack.remove(current_id_str)
            return False

        job = db.query(Job).filter(Job.id == current_uuid).first()
        if job and job.depends_on:
            for parent_id in job.depends_on:
                parent_str = str(parent_id)
                if dfs(parent_str):
                    return True

        rec_stack.remove(current_id_str)
        return False

    for dep_id in depends_on:
        dep_str = str(dep_id)
        if new_job_id and dep_str == str(new_job_id):
            return True
        if dfs(dep_str):
            return True

    return False


def validate_dependencies(db: Session, depends_on: list[UUID], new_job_id: UUID | None = None):
    if not depends_on:
        return

    for dependency in depends_on:
        if dependency_exists(db, dependency) is None:
            raise ValueError(f"Dependency job {dependency} does not exist.")

    if detect_cycle(db, new_job_id, depends_on):
        raise ValueError("Circular dependency detected.")



def create_job(db: Session, job: JobCreate):
    new_job_id = uuid.uuid4()

    # Ensure every dependency exists and no cycles are created
    validate_dependencies(db, job.depends_on, new_job_id=new_job_id)

    # Check if any dependency is in failed, dead_letter, or blocked state
    initial_status = "queued"
    if job.depends_on:
        deps = db.query(Job).filter(Job.id.in_(job.depends_on)).all()
        if any(d.status in ("failed", "dead_letter", "blocked") for d in deps):
            initial_status = "blocked"

    # Store depends_on as string UUIDs for JSON/PostgreSQL ARRAY compatibility
    depends_on_list = [str(d) for d in job.depends_on]

    db_job = Job(
        id=new_job_id,
        task_name=job.task_name,
        args=job.args,
        priority=job.priority,
        max_retries=job.max_retries,
        depends_on=depends_on_list,
        status=initial_status
    )

    db.add(db_job)
    db.commit()
    db.refresh(db_job)
    return db_job


def dependencies_succeeded(db: Session, job: Job):
    if not job.depends_on:
        return True

    dep_uuids = [UUID(str(d)) for d in job.depends_on]
    dependencies = (
        db.query(Job)
        .filter(Job.id.in_(dep_uuids))
        .all()
    )

    return all(
        dependency.status == "succeeded"
        for dependency in dependencies
    )


def dependency_failed(db: Session, job: Job):
    if not job.depends_on:
        return False

    dep_uuids = [UUID(str(d)) for d in job.depends_on]
    dependencies = (
        db.query(Job)
        .filter(Job.id.in_(dep_uuids))
        .all()
    )

    return any(
        dependency.status in (
            "failed",
            "dead_letter",
            "blocked"
        )
        for dependency in dependencies
    )


def block_dependent_jobs(db: Session):
    updated = True

    while updated:
        updated = False

        queued_jobs = (
            db.query(Job)
            .filter(Job.status == "queued")
            .all()
        )

        for job in queued_jobs:
            if dependency_failed(db, job):
                job.status = "blocked"
                updated = True

        db.commit()