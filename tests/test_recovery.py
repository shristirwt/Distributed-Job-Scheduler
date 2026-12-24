from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from datetime import timedelta

import worker.scheduler as scheduler
import worker.recovery as recovery

from app.database import SessionLocal
from app.models import Job, JobExecution, Worker
from app.config import WORKER_TIMEOUT


def create_due_job(max_retries=0):

    with SessionLocal() as db:

        job = Job(
            name="generate_report",
            run_at=scheduler.database_now(db)
                   - timedelta(seconds=10),
            recurring=False,
            max_retries=max_retries
        )

        db.add(job)
        db.commit()
        db.refresh(job)

        return job.id


def create_abandoned_job(max_retries):

    scheduler.record_heartbeat()

    create_due_job(max_retries=max_retries)

    with SessionLocal() as db:

        job_id, _, execution_id = (
            scheduler.claim_job(db)
        )

        worker = db.get(
            Worker,
            scheduler.WORKER_ID
        )

        worker.last_heartbeat = (
            scheduler.database_now(db)
            - timedelta(seconds=WORKER_TIMEOUT + 5)
        )

        db.commit()

        return job_id, execution_id
    
    
def test_concurrent_job_claiming():

    job_id = create_due_job()

    barrier = Barrier(2, timeout=5)

    def claim():

        with SessionLocal() as db:

            barrier.wait()

            return scheduler.claim_job(db)

    with ThreadPoolExecutor(max_workers=2) as executor:

        future1 = executor.submit(claim)
        future2 = executor.submit(claim)

        results = [
            future1.result(timeout=10),
            future2.result(timeout=10)
        ]

    successful_claims = [
        result
        for result in results
        if result is not None
    ]

    assert len(successful_claims) == 1

    with SessionLocal() as db:

        execution_count = db.query(
            JobExecution
        ).filter(
            JobExecution.job_id == job_id
        ).count()

        assert execution_count == 1
        
        
def test_skip_locked_job():

    first_job_id = create_due_job()
    second_job_id = create_due_job()

    with SessionLocal() as db1:

        locked_job = db1.query(Job).filter(
            Job.id == first_job_id
        ).with_for_update().one()

        with SessionLocal() as db2:

            result = scheduler.claim_job(db2)

            assert result is not None

            claimed_job_id, _, _ = result

            assert claimed_job_id == second_job_id
            
            
def test_crash_recovery_with_retry(monkeypatch):

    old_worker_id = scheduler.WORKER_ID

    job_id, old_execution_id = (
        create_abandoned_job(max_retries=1)
    )

    with SessionLocal() as db:

        abandoned = recovery.find_abandoned_jobs(db)

        assert any(
            job["job_id"] == job_id
            for job in abandoned
        )

    assert recovery.recover_abandoned_jobs() == 1

    with SessionLocal() as db:

        job = db.get(Job, job_id)
        execution = db.get(
            JobExecution, old_execution_id
        )

        assert execution.status == "ABANDONED"
        assert job.status == "SCHEDULED"
        assert job.retry_count == 1
        assert job.active_execution_id is None

        # Simulate the retry waiting period ending
        job.run_at = (
            scheduler.database_now(db)
            - timedelta(seconds=1)
        )

        db.commit()

    # Simulate a different worker
    new_worker_id = "test-recovery-worker"

    monkeypatch.setattr(
        scheduler,
        "WORKER_ID",
        new_worker_id
    )

    scheduler.record_heartbeat()

    with SessionLocal() as db:

        _, _, new_execution_id = (
            scheduler.claim_job(db)
        )

        assert new_execution_id != old_execution_id

        # Simulate the original worker returning
        monkeypatch.setattr(
            scheduler,
            "WORKER_ID",
            old_worker_id
        )

        assert scheduler.handle_success(
            db, job_id, old_execution_id
        ) is False

        # Restore the current worker
        monkeypatch.setattr(
            scheduler,
            "WORKER_ID",
            new_worker_id
        )

        assert scheduler.handle_success(
            db, job_id, new_execution_id
        )

        job = db.get(Job, job_id)

        assert job.status == "COMPLETED"

        executions = db.query(
            JobExecution
        ).filter(
            JobExecution.job_id == job_id
        ).order_by(JobExecution.id).all()

        assert len(executions) == 2
        assert executions[0].status == "ABANDONED"
        assert executions[1].status == "SUCCESS"
        
        
def test_crash_recovery_without_retries():

    job_id, execution_id = (
        create_abandoned_job(max_retries=0)
    )

    assert recovery.recover_abandoned_jobs() == 1

    with SessionLocal() as db:

        job = db.get(Job, job_id)
        execution = db.get(JobExecution, execution_id)

        assert job.status == "FAILED"
        assert execution.status == "ABANDONED"
        assert job.active_execution_id is None
        
        
def test_healthy_worker_not_recovered():

    scheduler.record_heartbeat()

    create_due_job()

    with SessionLocal() as db:

        job_id, _, execution_id = (
            scheduler.claim_job(db)
        )

        abandoned = recovery.find_abandoned_jobs(db)

        assert not any(
            job["job_id"] == job_id
            for job in abandoned
        )

    assert recovery.recover_abandoned_jobs() == 0

    with SessionLocal() as db:

        job = db.get(Job, job_id)

        assert job.status == "RUNNING"
        assert job.active_execution_id == execution_id