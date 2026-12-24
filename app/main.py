from fastapi import FastAPI, Depends, HTTPException, status
from contextlib import asynccontextmanager
from pydantic import BaseModel, model_validator, AwareDatetime, Field
from datetime import timedelta
from sqlalchemy.orm import Session
from sqlalchemy import text, func
from app.database import SessionLocal, init_db
from app.models import Job as JobModel, JobExecution, Worker
from app.config import WORKER_TIMEOUT
from worker.tasks import JOB_FUNCTIONS
from worker.recovery import find_abandoned_jobs
import logging


logger = logging.getLogger("main")

@asynccontextmanager
async def lifespan(app: FastAPI):

    init_db()

    logger.info("Database initialized successfully.")
    logger.info("API server started.")

    yield

    logger.info("API server stopped.")    

app = FastAPI(lifespan=lifespan)

# Database session
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
        

def serialize_job(job):

    return {
        "id": job.id,
        "name": job.name,
        "run_at": job.run_at,
        "recurring": job.recurring,
        "interval_seconds": job.interval_seconds,
        "status": job.status,
        "max_retries": job.max_retries,
        "retry_count": job.retry_count
    }
 
       
def get_worker_status(worker, current_time):

    if worker.status == "STOPPED":
        return "STOPPED"

    timeout_time = current_time - timedelta(
        seconds=WORKER_TIMEOUT
    )

    if worker.last_heartbeat < timeout_time:
        return "OFFLINE"

    return "ONLINE"


def get_worker_snapshot(db: Session):

    current_time = db.query(func.now()).scalar()

    workers = db.query(Worker).order_by(
        Worker.started_at.desc()
    ).all()

    worker_list = []

    for worker in workers:

        worker_list.append({
            "worker_id": worker.worker_id,
            "hostname": worker.hostname,
            "pid": worker.pid,
            "started_at": worker.started_at,
            "last_heartbeat": worker.last_heartbeat,
            "status": get_worker_status(
                worker,
                current_time
            )
        })

    return worker_list
        
        
def get_job_for_update(db: Session, job_id: int):

    job = db.query(JobModel).filter(
        JobModel.id == job_id
    ).with_for_update().first()

    if job is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return job
    

@app.get("/scheduler/status")
def scheduler_status(db: Session = Depends(get_db)):

    workers = get_worker_snapshot(db)

    active_workers = sum(
        w["status"] == "ONLINE" for w in workers
    )

    return {
        "scheduler": (
            "running" if active_workers > 0
            else "no_online_workers"
        ),
        "mode": "external",
        "active_workers": active_workers
    }
    

@app.get("/health")
def health(db: Session = Depends(get_db)):

    try:
        db.execute(text("SELECT 1"))

        workers = get_worker_snapshot(db)

        active_workers = sum(
            w["status"] == "ONLINE" for w in workers
        )

    except Exception:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database unavailable"
        )

    return {
        "application": "running",
        "database": "running",
        "scheduler": (
            "running" if active_workers > 0
            else "no_online_workers"
        ),
        "scheduler_mode": "external",
        "active_workers": active_workers
    }
    
    
@app.get("/tasks")
async def get_tasks():
    return {
        "tasks": [
            {
                "name": name,
                "description": task_info["description"]
            }
            for name, task_info in JOB_FUNCTIONS.items()
        ]
    }


class Job(BaseModel):

    name: str
    run_at: AwareDatetime
    recurring: bool = False

    interval_seconds: int | None = Field(
        default=None,
        gt=0,
        le=2147483647
    )

    max_retries: int = Field(
        default=0,
        ge=0,
        le=10
    )

    @model_validator(mode="after")
    def validate_interval(self):

        if self.recurring and self.interval_seconds is None:

            raise ValueError(
                "interval_seconds is required "
                "for recurring jobs"
            )

        return self


class JobUpdate(Job):
    pass


@app.get("/")
async def root():
    return {"message" : "Hello world"}

@app.post("/jobs")
def create_jobs(job: Job, db: Session = Depends(get_db)):
    
    if job.name not in JOB_FUNCTIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown job: {job.name}"
        )
        
    new_job = JobModel(
        name=job.name,
        run_at=job.run_at,
        recurring=job.recurring,
        interval_seconds = job.interval_seconds,
        max_retries= job.max_retries
    )
    
    db.add(new_job)
    db.commit()
    db.refresh(new_job)
    
    return {
        "message": "Job Posted",
        "job": serialize_job(new_job)
    }

@app.get("/jobs")
def get_jobs(skip: int=0, limit: int=10, db: Session = Depends(get_db)):
    
    if skip < 0:
        raise HTTPException(
            status_code=400,
            detail="skip cannot be negative"
        )
    
    if limit <= 0:
        raise HTTPException(
            status_code=400,
            detail="limit must be greater than 0"
        )
    
    if limit > 100:
        raise HTTPException(
            status_code=400,
            detail="limit cannot be greater than 100"
        )
    
    jobs = db.query(JobModel).order_by(JobModel.id.asc()).offset(skip).limit(limit).all()
    
    total_jobs = db.query(JobModel).count()
    
    return {
        "message": "Jobs Found",
        "skip": skip,
        "limit": limit,
        "total_jobs": total_jobs,
        "jobs": [
            serialize_job(job)
            for job in jobs
        ]
    }

@app.get("/jobs/{job_id}")
def get_job_by_id(
    job_id: int,
    db: Session = Depends(get_db)
):

    job = db.query(JobModel).filter(
        JobModel.id == job_id
    ).first()

    if job is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return {
        "message": "Job Found",
        "job": serialize_job(job)
    }


@app.delete("/jobs/{job_id}")
def delete_job_by_id(job_id: int, db: Session = Depends(get_db)):
    
    job = get_job_for_update(db, job_id)

    if job.status == "RUNNING":
        raise HTTPException(
            status_code=409,
            detail="Cannot delete a running job"
        )
    
    deleted_job = serialize_job(job)

    db.delete(job)
    db.commit()

    return {
        "message": "Job deleted",
        "job": deleted_job
    }
    

@app.put("/jobs/{job_id}")
def update_job(job_id: int, job_data: JobUpdate, db: Session = Depends(get_db)):
    
    if job_data.name not in JOB_FUNCTIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown job: {job_data.name}"
        )
    
    job = get_job_for_update(db, job_id)

    if job.status == "RUNNING":
        raise HTTPException(
            status_code=409,
            detail="Cannot update a running job"
        )
    
    job.name = job_data.name
    job.run_at = job_data.run_at
    job.recurring = job_data.recurring
    job.interval_seconds = job_data.interval_seconds
    job.status = "SCHEDULED"
    job.max_retries = job_data.max_retries 
    job.retry_count = 0
    
    db.commit()
    db.refresh(job)
    
    return {
        "message": "Job Updated",
        "job": serialize_job(job)
    }
    
    
@app.get("/jobs/{job_id}/executions")
def get_job_executions(job_id: int, db: Session=Depends(get_db)):
    
    job = db.query(JobModel).filter(JobModel.id == job_id).first()
    
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    
    executions = db.query(JobExecution).filter(
        JobExecution.job_id == job_id
    ).order_by(
        JobExecution.started_at.asc()
    ).all()
    
    return {
        "job_id": job_id,
        "executions": [
            {
            "id": execution.id,
            "worker_id": execution.worker_id,
            "started_at": execution.started_at,
            "finished_at": execution.finished_at,
            "status": execution.status
        }
            for execution in executions
        ]
    }
    
    
@app.put("/jobs/{job_id}/pause")
def pause_job(job_id: int, db:Session = Depends(get_db)):
    
    job = get_job_for_update(db, job_id)
    
    if job.status != "SCHEDULED":
        raise HTTPException(status_code=400, detail="Only scheduled jobs can be paused")
    
    job.status = "PAUSED"
    db.commit()
    db.refresh(job)
    
    return {
        "message": "Job Paused",
        "job": serialize_job(job)
    }
    
    
@app.put("/jobs/{job_id}/resume")
def resume_job(job_id: int, db: Session=Depends(get_db)):
    
    job = get_job_for_update(db, job_id)
    
    if job.status != "PAUSED":
        raise HTTPException(status_code=400, detail="Only paused jobs can be resumed")
    
    job.status = "SCHEDULED"
    db.commit()
    db.refresh(job)
    
    return {
        "message": "Job Resumed",
        "job": serialize_job(job)
    }
    
    
@app.get("/workers")
def get_workers(db: Session = Depends(get_db)):

    workers = get_worker_snapshot(db)

    return {
        "total_workers": len(workers),

        "online_workers": sum(
            w["status"] == "ONLINE" for w in workers
        ),

        "offline_workers": sum(
            w["status"] == "OFFLINE" for w in workers
        ),

        "stopped_workers": sum(
            w["status"] == "STOPPED" for w in workers
        ),

        "workers": workers
    }
    
    
@app.get("/recovery/abandoned-jobs")
def get_abandoned_jobs(
    db: Session = Depends(get_db)
):

    abandoned_jobs = find_abandoned_jobs(db)

    return {
        "total_abandoned_jobs": len(abandoned_jobs),
        "jobs": abandoned_jobs
    }