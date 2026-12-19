import threading
import logging
from datetime import datetime, timedelta
from database import SessionLocal
from models import Job, JobExecution, Worker
from tasks import JOB_FUNCTIONS
from config import SCHEDULER_INTERVAL, RETRY_BASE_DELAY, HEARTBEAT_INTERVAL
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import func, update
from sqlalchemy.dialects.postgresql import insert
import signal
import os
import socket
import uuid


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s"
)

logger = logging.getLogger("scheduler")

WORKER_ID = (
    f"{socket.gethostname()[:64]}-"
    f"{os.getpid()}-"
    f"{uuid.uuid4().hex}"
)


scheduler_stop_event = threading.Event()


def execute_job(job):
    logger.info(f"Executing job: {job.name}")
    logger.info(f"Job id: {job.id}")
    logger.info(f"Executing on worker: {WORKER_ID}")
    
    task_info = JOB_FUNCTIONS.get(job.name)

    if task_info is None:
        raise Exception(f"Unknown job: {job.name}")

    task = task_info["function"]

    task()
    
    logger.info(f"Job {job.id} executed successfully!")
    


def claim_job(db):
    try:
        job = db.query(Job).filter(
            Job.status == "SCHEDULED",
            Job.run_at <= datetime.now()
        ).order_by(
            Job.run_at.asc(),
            Job.id.asc()
        ).with_for_update(skip_locked=True).first()

        if job is None:
            db.rollback()
            return None

        job.status = "RUNNING"

        execution = JobExecution(
            job_id=job.id,
            worker_id=WORKER_ID,
            started_at=datetime.now(),
            status="RUNNING"
        )

        db.add(execution)

        db.commit()

        return job, execution

    except Exception:
        db.rollback()
        raise


def handle_success(db, job, execution):
    execution.finished_at = datetime.now()
    execution.status = "SUCCESS"

    if job.recurring:
        job.run_at = datetime.now() + timedelta(
            seconds=job.interval_seconds
        )
        job.status = "SCHEDULED"
    else:
        job.status = "COMPLETED"

    job.retry_count = 0
    db.commit()


def handle_failure(db, job, execution, error):
    logger.error(f"Job {job.id} failed: {error}")

    execution.finished_at = datetime.now()
    execution.status = "FAILED"

    if job.retry_count < job.max_retries:
        job.retry_count += 1

        delay = RETRY_BASE_DELAY * (2 ** (job.retry_count - 1))

        job.run_at = datetime.now() + timedelta(seconds=delay)
        job.status = "SCHEDULED"

        logger.warning(
            f"Retrying job {job.id} "
            f"({job.retry_count}/{job.max_retries}) "
            f"after {delay} seconds"
        )

    else:
        job.status = "FAILED"
        logger.error(f"Job {job.id} permanently failed")

    db.commit()
    
    
def check_jobs():
    db = SessionLocal()

    try:
        while not scheduler_stop_event.is_set():

            result = claim_job(db)

            if result is None:
                break

            job, execution = result

            try:
                execute_job(job)

            except Exception as e:
                handle_failure(db, job, execution, e)

            else:
                handle_success(db, job, execution)

    finally:
        db.close()


def record_heartbeat():

    with SessionLocal() as db:

        stmt = insert(Worker).values(
            worker_id=WORKER_ID,
            hostname=socket.gethostname()[:255],
            pid=os.getpid(),
            status="ONLINE"
        )

        stmt = stmt.on_conflict_do_update(
            index_elements=[Worker.worker_id],
            set_={
                "last_heartbeat": func.now(),
                "status": "ONLINE"
            }
        )

        db.execute(stmt)
        db.commit()
        
        
def heartbeat_loop(stop_event):

    while not stop_event.wait(HEARTBEAT_INTERVAL):

        try:
            record_heartbeat()

        except Exception:
            logger.exception(
                "Failed to update worker heartbeat."
            )        


def mark_worker_stopped():

    with SessionLocal() as db:

        stmt = update(Worker).where(
            Worker.worker_id == WORKER_ID
        ).values(
            status="STOPPED"
        )

        db.execute(stmt)
        db.commit()

        
def start_scheduler():

    logger.info(
        f"Scheduler started. Worker ID: {WORKER_ID}"
    )

    # Register the worker before claiming jobs
    while not scheduler_stop_event.is_set():

        try:
            record_heartbeat()
            break

        except Exception:
            logger.exception(
                "Worker registration failed. Retrying..."
            )

            scheduler_stop_event.wait(SCHEDULER_INTERVAL)

    else:
        return

    heartbeat_stop_event = threading.Event()

    heartbeat_thread = threading.Thread(
        target=heartbeat_loop,
        args=(heartbeat_stop_event,),
        daemon=True
    )

    heartbeat_thread.start()

    try:

        while not scheduler_stop_event.is_set():

            try:
                check_jobs()

            except SQLAlchemyError:
                logger.exception(
                    "Database error. Scheduler will retry."
                )

            except Exception:
                logger.exception(
                    "Unexpected scheduler error."
                )

            scheduler_stop_event.wait(SCHEDULER_INTERVAL)

    finally:

        heartbeat_stop_event.set()
        heartbeat_thread.join()

        try:
            mark_worker_stopped()

        except Exception:
            logger.exception(
                "Failed to update worker status."
            )

        logger.info("Scheduler stopped.")
        
        
def stop_scheduler(signum, frame):
    logger.info("Shutdown signal received.")
    scheduler_stop_event.set()


if __name__ == "__main__":

    signal.signal(signal.SIGINT, stop_scheduler)
    signal.signal(signal.SIGTERM, stop_scheduler)

    start_scheduler()