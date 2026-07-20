import os
import time
from datetime import datetime, UTC, timedelta

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

# --------------------------------------------------
# Database Configuration
# --------------------------------------------------

from app.database import SessionLocal, engine


STALE_TIMEOUT = 15      # seconds
SCAN_INTERVAL = 10      # seconds


# --------------------------------------------------
# Requeue Stale Jobs
# --------------------------------------------------

def scan_for_stale_jobs():

    session = SessionLocal()

    try:

        stale_time = datetime.now(UTC) - timedelta(seconds=STALE_TIMEOUT)

        stale_jobs = session.execute(
            text("""
                SELECT id, worker_id, last_heartbeat
                FROM jobs
                WHERE status='running'
                AND last_heartbeat IS NOT NULL
                AND last_heartbeat < :stale_time
            """),
            {
                "stale_time": stale_time
            }
        ).mappings().all()

        if stale_jobs:

            print(f"\nFound {len(stale_jobs)} stale job(s).")

        for job in stale_jobs:

            print(
                f"Requeuing Job {job['id']} "
                f"(Worker {job['worker_id']} appears dead)"
            )

            session.execute(
                text("""
                    UPDATE jobs
                    SET
                        status='queued',
                        started_at=NULL,
                        worker_id=NULL,
                        last_heartbeat=NULL,
                        next_attempt_at=NOW()
                    WHERE id=:job_id
                """),
                {
                    "job_id": job["id"]
                }
            )

        session.commit()

    except Exception as e:

        session.rollback()

        print(f"Reaper Error: {e}")

    finally:

        session.close()


# --------------------------------------------------
# Main
# --------------------------------------------------

if __name__ == "__main__":

    print("=" * 60)
    print("Mini Task Scheduler Reaper")
    print("=" * 60)

    while True:

        print("Scanning for stale jobs...")

        scan_for_stale_jobs()

        time.sleep(SCAN_INTERVAL)