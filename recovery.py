from datetime import timedelta
from sqlalchemy import and_, or_, func
from models import Job, JobExecution, Worker
from config import WORKER_TIMEOUT
import logging
from database import SessionLocal
from config import RETRY_BASE_DELAY

logger = logging.getLogger("recovery")


def find_abandoned_jobs(db):

    current_time = db.query(
        func.clock_timestamp()
    ).scalar()

    timeout_time = current_time - timedelta(
        seconds=WORKER_TIMEOUT
    )

    rows = db.query(
        Job, JobExecution, Worker
    ).select_from(Job).outerjoin(
        JobExecution,
        and_(
            JobExecution.job_id == Job.id,
            JobExecution.status == "RUNNING"
        )
    ).outerjoin(
        Worker,
        Worker.worker_id == JobExecution.worker_id
    ).filter(
        Job.status == "RUNNING",
        or_(
            JobExecution.id.is_(None),
            Worker.worker_id.is_(None),
            Worker.status == "STOPPED",
            Worker.last_heartbeat < timeout_time
        )
    ).all()

    abandoned_jobs = []

    for job, execution, worker in rows:

        if execution is None:
            reason = "MISSING_EXECUTION"

        elif worker is None:
            reason = "UNKNOWN_WORKER"

        elif worker.status == "STOPPED":
            reason = "WORKER_STOPPED"

        else:
            reason = "HEARTBEAT_EXPIRED"

        abandoned_jobs.append({
            "job_id": job.id,
            "name": job.name,
            "status": job.status,

            "execution_id": (
                execution.id if execution else None
            ),

            "worker_id": (
                execution.worker_id if execution else None
            ),

            "last_heartbeat": (
                worker.last_heartbeat if worker else None
            ),

            "reason": reason
        })

    return abandoned_jobs


def recover_job(job_id, execution_id):

    with SessionLocal() as db:

        with db.begin():

            job = db.query(Job).filter(
                Job.id == job_id
            ).with_for_update(
                skip_locked=True
            ).first()

            if (
                job is None
                or job.status != "RUNNING"
                or job.active_execution_id != execution_id
            ):
                return False

            execution = db.query(JobExecution).filter(
                JobExecution.id == execution_id,
                JobExecution.job_id == job_id,
                JobExecution.status == "RUNNING"
            ).with_for_update().first()

            if execution is None:
                return False

            worker = db.query(Worker).filter(
                Worker.worker_id == execution.worker_id
            ).with_for_update().first()

            if worker is None:
                return False

            now = db.query(
                func.clock_timestamp()
            ).scalar()

            timeout_time = now - timedelta(
                seconds=WORKER_TIMEOUT
            )

            # Verify that the worker is still unavailable
            if (
                worker.status != "STOPPED"
                and worker.last_heartbeat >= timeout_time
            ):
                return False

            execution.status = "ABANDONED"
            execution.finished_at = now

            job.active_execution_id = None

            if job.retry_count < job.max_retries:

                job.retry_count += 1

                delay = RETRY_BASE_DELAY * (
                    2 ** (job.retry_count - 1)
                )

                job.run_at = now + timedelta(
                    seconds=delay
                )

                job.status = "SCHEDULED"

            else:
                job.status = "FAILED"

            new_status = job.status

        logger.warning(
            f"Recovered abandoned job {job_id}. "
            f"New status: {new_status}"
        )

        return True
    
    
def recover_abandoned_jobs():

    recovered_count = 0

    with SessionLocal() as db:

        abandoned_jobs = find_abandoned_jobs(db)

    for job in abandoned_jobs:

        if job["execution_id"] is None:
            continue

        if recover_job(
            job["job_id"],
            job["execution_id"]
        ):
            recovered_count += 1

    if recovered_count > 0:

        logger.info(
            f"Recovered {recovered_count} abandoned jobs."
        )

    return recovered_count