import uuid
from uuid import UUID
from datetime import datetime, UTC, timedelta
import os
import time
from io import BytesIO

import requests
from PIL import Image
from dotenv import load_dotenv

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

# --------------------------------------------------
# Database Configuration
# --------------------------------------------------

from app.database import SessionLocal, engine
from app.models import Job
from app.crud import dependencies_succeeded


# Unique ID for this worker instance
WORKER_ID = str(uuid.uuid4())[:8]


# --------------------------------------------------
# Claim Next Eligible Job
# --------------------------------------------------

def claim_next_job():

    session = SessionLocal()

    try:

        session.begin()

        if engine.dialect.name == "postgresql":
            job = session.execute(
                text("""
                    SELECT *
                    FROM jobs j
                    WHERE j.status = 'queued'
                      AND j.next_attempt_at <= NOW()

                      -- Every dependency must be succeeded
                      AND NOT EXISTS (

                            SELECT 1
                            FROM jobs d
                            WHERE d.id = ANY(j.depends_on)
                              AND d.status <> 'succeeded'

                      )

                    ORDER BY
                        j.priority DESC,
                        j.created_at ASC

                    FOR UPDATE SKIP LOCKED

                    LIMIT 1
                """)
            ).mappings().first()
        else:
            queued_jobs = session.query(Job).filter(Job.status == 'queued').order_by(Job.priority.desc(), Job.created_at.asc()).limit(10).all()
            eligible_job = None
            for j in queued_jobs:
                if dependencies_succeeded(session, j):
                    eligible_job = j
                    break
            if eligible_job is None:
                session.commit()
                return None
            job = {
                "id": str(eligible_job.id),
                "task_name": eligible_job.task_name,
                "args": eligible_job.args,
                "priority": eligible_job.priority,
                "status": eligible_job.status
            }

        if job is None:
            session.commit()
            return None

        job_uuid = UUID(str(job["id"]))

        db_job = session.query(Job).filter(Job.id == job_uuid).first()
        if db_job:
            db_job.status = 'running'
            db_job.started_at = datetime.now(UTC)
            db_job.worker_id = WORKER_ID
            db_job.last_heartbeat = datetime.now(UTC)

        session.commit()

        return job

    except Exception:

        session.rollback()

        raise

    finally:

        session.close()


# --------------------------------------------------
# Lease Check
# --------------------------------------------------

def still_owns_job(job_id):

    session = SessionLocal()

    try:
        job_uuid = UUID(str(job_id))
        db_job = session.query(Job).filter(Job.id == job_uuid).first()
        return db_job is not None and db_job.worker_id == WORKER_ID

    finally:

        session.close()


# --------------------------------------------------
# Heartbeat
# --------------------------------------------------

def update_heartbeat(job_id):

    if not still_owns_job(job_id):
        return False

    session = SessionLocal()

    try:
        job_uuid = UUID(str(job_id))
        db_job = session.query(Job).filter(Job.id == job_uuid).first()
        if db_job:
            db_job.last_heartbeat = datetime.now(UTC)
            session.commit()
            return True
        return False

    finally:

        session.close()


# --------------------------------------------------
# Execute Task
# --------------------------------------------------

def execute_job(job):

    task_name = job["task_name"]
    args = job["args"]

    if task_name == "sleep":

        seconds = args.get("seconds", 1)

        print(f"[{WORKER_ID}] Sleeping for {seconds} seconds...")

        for _ in range(seconds):

            time.sleep(1)

            if not update_heartbeat(job["id"]):

                print(f"[{WORKER_ID}] Lease lost. Stopping execution.")

                return

        print(f"[{WORKER_ID}] Sleep finished.")

    elif task_name == "resize_image":

        url = args["url"]
        width = args["width"]
        height = args["height"]

        print(f"[{WORKER_ID}] Downloading image...")

        response = requests.get(url, timeout=30)
        response.raise_for_status()

        image = Image.open(BytesIO(response.content))

        image = image.resize((width, height))

        os.makedirs("output", exist_ok=True)

        filename = os.path.join(
            "output",
            f"{job['id']}.jpg"
        )

        image.save(filename)

        if not update_heartbeat(job["id"]):

            print(f"[{WORKER_ID}] Lease lost. Stopping execution.")

            return

        print(f"[{WORKER_ID}] Image saved to {filename}")

    else:

        raise Exception(f"Unknown task '{task_name}'")


# --------------------------------------------------
# Block Dependent Jobs
# --------------------------------------------------

def block_dependent_jobs(failed_job_id):

    session = SessionLocal()

    try:
        to_block = [str(failed_job_id)]
        while to_block:
            curr_id = to_block.pop(0)
            if engine.dialect.name == "postgresql":
                queued_deps = session.execute(
                    text("""
                        UPDATE jobs
                        SET status='blocked'
                        WHERE status='queued'
                          AND :curr_id = ANY(depends_on)
                        RETURNING id
                    """),
                    {
                        "curr_id": curr_id
                    }
                ).fetchall()

                for row in queued_deps:
                    to_block.append(str(row[0]))
            else:
                queued_jobs = session.query(Job).filter(Job.status == "queued").all()
                for j in queued_jobs:
                    if j.depends_on and curr_id in [str(d) for d in j.depends_on]:
                        j.status = "blocked"
                        to_block.append(str(j.id))

        session.commit()

    except Exception as e:
        session.rollback()
        print(f"[{WORKER_ID}] Error in block_dependent_jobs: {e}")

    finally:

        session.close()


# --------------------------------------------------
# Mark Success
# --------------------------------------------------

def mark_job_success(job_id):

    session = SessionLocal()

    try:
        job_uuid = UUID(str(job_id))
        db_job = session.query(Job).filter(Job.id == job_uuid).first()

        if db_job is None or db_job.worker_id != WORKER_ID:
            print(f"[{WORKER_ID}] Lease lost. Job already reassigned.")
            session.rollback()
            return

        db_job.status = 'succeeded'
        db_job.finished_at = datetime.now(UTC)
        db_job.worker_id = None
        db_job.last_heartbeat = None

        session.commit()

        print(f"[{WORKER_ID}] Job marked as succeeded.")

    finally:

        session.close()


# --------------------------------------------------
# Mark Failure
# --------------------------------------------------

def mark_job_failed(job_id, error):

    session = SessionLocal()

    try:
        job_uuid = UUID(str(job_id))
        db_job = session.query(Job).filter(Job.id == job_uuid).first()
        if db_job is None:
            return

        retry_count = db_job.retry_count + 1
        max_retries = db_job.max_retries

        if retry_count <= max_retries:
            delay = 2 ** retry_count
            next_attempt = datetime.now(UTC) + timedelta(seconds=delay)

            db_job.status = 'queued'
            db_job.retry_count = retry_count
            db_job.next_attempt_at = next_attempt
            db_job.error_message = str(error)
            db_job.worker_id = None
            db_job.last_heartbeat = None

            print(
                f"[{WORKER_ID}] Retry "
                f"{retry_count}/{max_retries} "
                f"scheduled in {delay} seconds."
            )
            session.commit()

        else:
            db_job.status = 'dead_letter'
            db_job.retry_count = retry_count
            db_job.finished_at = datetime.now(UTC)
            db_job.error_message = str(error)
            db_job.worker_id = None
            db_job.last_heartbeat = None

            session.commit()

            print(
                f"[{WORKER_ID}] Job moved to dead_letter."
            )

            # Block dependent jobs
            block_dependent_jobs(job_id)

    except Exception:

        session.rollback()
        raise

    finally:

        session.close()


# --------------------------------------------------
# Main
# --------------------------------------------------

if __name__ == "__main__":

    print("=" * 60)
    print(f"Mini Task Scheduler Worker [{WORKER_ID}]")
    print("=" * 60)

    while True:

        job = claim_next_job()

        if job is None:

            time.sleep(0.1)
            continue

        print(f"\n[{WORKER_ID}] Claimed Job : {job['id']}")
        print(f"[{WORKER_ID}] Task        : {job['task_name']}")

        try:

            execute_job(job)

            if still_owns_job(job["id"]):

                mark_job_success(job["id"])

                print(
                    f"[{WORKER_ID}] Job completed successfully."
                )

            else:

                print(
                    f"[{WORKER_ID}] Job ownership lost. "
                    f"Not marking as completed."
                )

        except Exception as e:

            print(f"[{WORKER_ID}] Job failed: {e}")

            if still_owns_job(job["id"]):

                mark_job_failed(job["id"], e)

            else:

                print(
                    f"[{WORKER_ID}] Lease lost. "
                    f"Skipping failure handling."
                )