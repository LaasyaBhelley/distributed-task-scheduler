import os
import json
import asyncio
import select
from contextlib import asynccontextmanager
from typing import List
from uuid import UUID

from fastapi import FastAPI, Depends, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy.orm import Session
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

from .database import Base, engine, get_db, DATABASE_URL
from . import models
from .schemas import JobCreate, JobResponse, JobStatus, BatchJobCreate, BatchJobResponse
from .models import Job
from .crud import create_job, get_job, get_all_jobs

# Create database tables
Base.metadata.create_all(bind=engine)


# WebSocket Connection Manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                disconnected.append(connection)
        for connection in disconnected:
            self.disconnect(connection)


manager = ConnectionManager()


async def postgres_listener():
    if "postgresql" not in DATABASE_URL:
        print("[WS Listener] SQLite local mode active. Skiping PostgreSQL LISTEN.")
        return
    raw_dsn = DATABASE_URL.replace("postgresql+psycopg2://", "postgresql://")

    while True:
        try:
            conn = psycopg2.connect(raw_dsn)
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cursor = conn.cursor()
            cursor.execute("LISTEN job_status_change;")
            print("[WS Listener] Connected and listening on 'job_status_change'")

            while True:
                if select.select([conn], [], [], 0.5) == ([], [], []):
                    await asyncio.sleep(0.05)
                    continue
                conn.poll()
                while conn.notifies:
                    notify = conn.notifies.pop(0)
                    try:
                        payload = json.loads(notify.payload)
                        await manager.broadcast({"event": "job_updated", "job": payload})
                    except Exception as e:
                        print(f"[WS Listener] Error broadcasting notify: {e}")
        except Exception as e:
            print(f"[WS Listener] Connection error: {e}. Retrying in 2 seconds...")
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    listener_task = asyncio.create_task(postgres_listener())
    yield
    listener_task.cancel()


app = FastAPI(
    title="Mini Task Scheduler",
    lifespan=lifespan
)


# Serve Static files if directory exists
static_dir = os.path.join(os.path.dirname(__file__), "static")
if os.path.exists(static_dir):
    app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/", response_class=HTMLResponse)
@app.get("/dashboard", response_class=HTMLResponse)
def get_dashboard():
    dashboard_path = os.path.join(os.path.dirname(__file__), "static", "dashboard.html")
    if os.path.exists(dashboard_path):
        return FileResponse(dashboard_path)
    return "<h1>Dashboard template not found</h1>"


@app.post("/jobs", response_model=JobResponse)
def submit_job(
    job: JobCreate,
    db: Session = Depends(get_db)
):
    try:
        return create_job(db, job)
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail=str(e)
        )


@app.post("/jobs/batch", response_model=BatchJobResponse)
def submit_batch_jobs(
    batch: BatchJobCreate,
    db: Session = Depends(get_db)
):
    created_jobs = []
    try:
        for job in batch.jobs:
            created_jobs.append(create_job(db, job))
        return {"jobs": created_jobs}
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail=str(e)
        )


@app.get("/jobs", response_model=List[JobStatus])
def list_jobs(
    limit: int = 100,
    offset: int = 0,
    db: Session = Depends(get_db)
):
    return get_all_jobs(db, limit=limit, offset=offset)


@app.get("/jobs/stats")
def job_stats(db: Session = Depends(get_db)):
    queued = db.query(Job).filter(Job.status == "queued").count()
    running = db.query(Job).filter(Job.status == "running").count()
    total = db.query(Job).count()
    return {"queued": queued, "running": running, "total": total}


@app.delete("/jobs")

def clear_jobs(db: Session = Depends(get_db)):
    db.query(Job).delete()
    db.commit()
    return {"message": "All jobs cleared"}


@app.get("/jobs/{job_id}", response_model=JobStatus)

def job_status(
    job_id: UUID,
    db: Session = Depends(get_db)
):
    job = get_job(db, job_id)
    if job is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )
    return job


@app.websocket("/ws/jobs")
async def websocket_endpoint(websocket: WebSocket, db: Session = Depends(get_db)):
    await manager.connect(websocket)
    try:
        jobs = get_all_jobs(db, limit=500)
        job_list = [JobStatus.model_validate(j).model_dump(mode="json") for j in jobs]
        await websocket.send_json({"event": "init", "jobs": job_list})
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception:
        manager.disconnect(websocket)