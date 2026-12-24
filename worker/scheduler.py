import threading
import logging
from datetime import timedelta
from app.database import SessionLocal
from app.models import Job, JobExecution, Worker
from worker.tasks import JOB_FUNCTIONS
from app.config import (
    SCHEDULER_INTERVAL,
    RETRY_BASE_DELAY,
    HEARTBEAT_INTERVAL,
    TASK_TIMEOUT
)
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import func, update
from sqlalchemy.dialects.postgresql import insert
from worker.recovery import recover_abandoned_jobs
import subprocess
import sys
from pathlib import Path
import signal
import os
import socket
import uuid
import time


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

class TaskTimeoutError(TimeoutError):
    pass

FINALIZATION_MAX_ATTEMPTS = 3
FINALIZATION_RETRY_DELAY = 2

def execute_job(job_id, job_name):

    logger.info(f"Executing job: {job_name}")
    logger.info(f"Job id: {job_id}")
    logger.info(f"Executing on worker: {WORKER_ID}")

    if job_name not in JOB_FUNCTIONS:
        raise Exception(f"Unknown job: {job_name}")

    process_options = {}

    if os.name == "nt":
        process_options["creationflags"] = (
            subprocess.CREATE_NEW_PROCESS_GROUP
        )

    else:
        process_options["start_new_session"] = True

    try:

        subprocess.run(
            [
                sys.executable,
                "-m",
                "worker.task_runner",
                job_name
            ],
            cwd=Path(__file__).resolve().parent.parent,
            timeout=TASK_TIMEOUT,
            check=True,
            **process_options
        )

    except subprocess.TimeoutExpired as e:

        raise TaskTimeoutError(
            f"Job {job_id} exceeded "
            f"{TASK_TIMEOUT} seconds"
        ) from e

    except subprocess.CalledProcessError as e:

        raise RuntimeError(
            f"Job {job_id} failed with exit code "
            f"{e.returncode}"
        ) from e

    logger.info(
        f"Job {job_id} executed successfully!"
    )
    

def database_now(db):
    return db.query(func.clock_timestamp()).scalar()


def claim_job(db):

    try:

        now = database_now(db)

        job = db.query(Job).filter(
            Job.status == "SCHEDULED",
            Job.run_at <= now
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
            started_at=now,
            status="RUNNING"
        )

        db.add(execution)

        db.flush()

        job.active_execution_id = execution.id

        job_id = job.id
        job_name = job.name
        execution_id = execution.id

        try:

            db.commit()

        except SQLAlchemyError:

            logger.exception(
                "Job claim commit failed. "
                "Stopping worker to allow safe recovery."
            )

            scheduler_stop_event.set()

            raise

        return job_id, job_name, execution_id

    except Exception:
        db.rollback()
        raise


def handle_success(db, job_id, execution_id):

    result = get_owned_execution(
        db, job_id, execution_id
    )

    if result is None:
        return False

    job, execution = result

    now = database_now(db)

    execution.finished_at = now
    execution.status = "SUCCESS"

    if job.recurring:

        job.run_at = now + timedelta(
            seconds=job.interval_seconds
        )

        job.status = "SCHEDULED"

    else:
        job.status = "COMPLETED"

    job.retry_count = 0
    job.active_execution_id = None

    db.commit()

    return True
    
    
def get_owned_execution(db, job_id, execution_id):

    job = db.query(Job).filter(
        Job.id == job_id
    ).populate_existing().with_for_update().first()

    if (
        job is None
        or job.status != "RUNNING"
        or job.active_execution_id != execution_id
    ):
        db.rollback()

        logger.warning(
            f"Stale execution rejected for job {job_id}"
        )

        return None

    execution = db.query(JobExecution).filter(
        JobExecution.id == execution_id,
        JobExecution.job_id == job_id,
        JobExecution.worker_id == WORKER_ID,
        JobExecution.status == "RUNNING"
    ).populate_existing().with_for_update().first()

    if execution is None:

        db.rollback()

        logger.warning(
            f"Worker ownership verification failed "
            f"for job {job_id}"
        )

        return None

    return job, execution


def handle_failure(db, job_id, execution_id, error):

    result = get_owned_execution(
        db, job_id, execution_id
    )

    if result is None:
        return False

    job, execution = result

    logger.error(f"Job {job.id} failed: {error}")

    now = database_now(db)

    execution.finished_at = now
    if isinstance(error, TaskTimeoutError):
        execution.status = "TIMEOUT"

    else:
        execution.status = "FAILED"

    if job.retry_count < job.max_retries:

        job.retry_count += 1

        delay = RETRY_BASE_DELAY * (
            2 ** (job.retry_count - 1)
        )

        job.run_at = now + timedelta(seconds=delay)
        job.status = "SCHEDULED"

        logger.warning(
            f"Retrying job {job.id} after {delay} seconds"
        )

    else:

        job.status = "FAILED"

        logger.error(
            f"Job {job.id} permanently failed"
        )

    job.active_execution_id = None

    db.commit()

    return True
    
    
def finalize_job(job_id, execution_id, error=None):

    for attempt in range(
        1, FINALIZATION_MAX_ATTEMPTS + 1
    ):

        try:

            with SessionLocal() as db:

                if error is None:

                    return handle_success(
                        db,
                        job_id,
                        execution_id
                    )

                return handle_failure(
                    db,
                    job_id,
                    execution_id,
                    error
                )

        except SQLAlchemyError:

            logger.exception(
                f"Finalization attempt {attempt} failed "
                f"for job {job_id}"
            )

            if attempt < FINALIZATION_MAX_ATTEMPTS:

                time.sleep(FINALIZATION_RETRY_DELAY)

        except Exception:

            logger.exception(
                f"Unexpected finalization error "
                f"for job {job_id}"
            )

            break

    logger.critical(
        f"Unable to finalize job {job_id}. "
        "Stopping worker to allow crash recovery."
    )

    scheduler_stop_event.set()

    return False

    
def check_jobs():

    while not scheduler_stop_event.is_set():

        recover_abandoned_jobs()

        with SessionLocal() as db:

            result = claim_job(db)

        if result is None:
            break

        job_id, job_name, execution_id = result

        try:

            execute_job(job_id, job_name)

        except Exception as e:

            finalize_job(
                job_id,
                execution_id,
                error=e
            )

        else:

            finalize_job(
                job_id,
                execution_id
            )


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