import pytest
import subprocess
import csv
import worker.scheduler as scheduler

from datetime import timedelta
from sqlalchemy.exc import SQLAlchemyError

from app.database import SessionLocal
from app.models import Job, JobExecution
from app.config import RETRY_BASE_DELAY

import csv


def create_job(delay=-10, **overrides):

    with SessionLocal() as db:

        values = {
            "name": "generate_report",
            "run_at": scheduler.database_now(db)
                      + timedelta(seconds=delay),
            "recurring": False,
            "max_retries": 0
        }

        values.update(overrides)

        job = Job(**values)

        db.add(job)
        db.commit()
        db.refresh(job)

        return job.id
    
    
def test_claim_due_job():

    future_job_id = create_job(delay=60)
    due_job_id = create_job(delay=-10)

    with SessionLocal() as db:

        result = scheduler.claim_job(db)

        assert result is not None

        job_id, job_name, execution_id = result

        assert job_id == due_job_id
        assert job_name == "generate_report"

        job = db.get(Job, job_id)
        execution = db.get(JobExecution, execution_id)

        assert job.status == "RUNNING"
        assert job.active_execution_id == execution_id
        assert execution.status == "RUNNING"

        future_job = db.get(Job, future_job_id)

        assert future_job.status == "SCHEDULED"
        
        
        
def test_successful_execution(tmp_path, monkeypatch):

    monkeypatch.setenv(
        "REPORT_DIR",
        str(tmp_path)
    )

    create_job()

    with SessionLocal() as db:

        job_id, job_name, execution_id = (
            scheduler.claim_job(db)
        )

    scheduler.execute_job(job_id, job_name)

    with SessionLocal() as db:

        assert scheduler.handle_success(
            db, job_id, execution_id
        )

        job = db.get(Job, job_id)
        execution = db.get(JobExecution, execution_id)

        assert job.status == "COMPLETED"
        assert job.active_execution_id is None
        assert execution.status == "SUCCESS"
        assert execution.finished_at is not None
        
        reports = list(
            tmp_path.glob("job_report_*.csv")
        )

        assert len(reports) == 1

        with reports[0].open(
            encoding="utf-8"
        ) as file:

            rows = list(csv.DictReader(file))

        assert any(
            row["status"] == "RUNNING"
            and int(row["job_count"]) == 1
            for row in rows
        )
        
        
def test_recurring_job():

    create_job(
        recurring=True,
        interval_seconds=60
    )

    with SessionLocal() as db:

        job_id, job_name, execution_id = (
            scheduler.claim_job(db)
        )

        scheduler.handle_success(
            db, job_id, execution_id
        )

        job = db.get(Job, job_id)
        execution = db.get(JobExecution, execution_id)

        assert job.status == "SCHEDULED"
        assert job.active_execution_id is None
        assert execution.status == "SUCCESS"

        assert job.run_at == (
            execution.finished_at
            + timedelta(seconds=60)
        )
        
        
        
def test_retry_after_failure():

    create_job(max_retries=1)

    with SessionLocal() as db:

        job_id, _, execution_id = (
            scheduler.claim_job(db)
        )

        scheduler.handle_failure(
            db,
            job_id,
            execution_id,
            RuntimeError("Simulated task failure")
        )

        job = db.get(Job, job_id)
        execution = db.get(JobExecution, execution_id)

        assert job.status == "SCHEDULED"
        assert job.retry_count == 1
        assert execution.status == "FAILED"

        assert job.run_at == (
            execution.finished_at
            + timedelta(seconds=RETRY_BASE_DELAY)
        )

        # Simulate the retry waiting period having elapsed
        job.run_at = (
            scheduler.database_now(db)
            - timedelta(seconds=1)
        )

        db.commit()

        _, _, retry_execution_id = (
            scheduler.claim_job(db)
        )

        assert retry_execution_id != execution_id

        scheduler.handle_failure(
            db,
            job_id,
            retry_execution_id,
            RuntimeError("Simulated retry failure")
        )

        job = db.get(Job, job_id)

        assert job.status == "FAILED"
        assert job.active_execution_id is None
        
        
def test_task_timeout(monkeypatch):

    def simulate_timeout(*args, **kwargs):

        raise subprocess.TimeoutExpired(
            cmd=args[0],
            timeout=kwargs["timeout"]
        )

    monkeypatch.setattr(
        scheduler.subprocess,
        "run",
        simulate_timeout
    )

    create_job(max_retries=0)

    with SessionLocal() as db:

        job_id, job_name, execution_id = (
            scheduler.claim_job(db)
        )

    with pytest.raises(
        scheduler.TaskTimeoutError
    ) as error:

        scheduler.execute_job(job_id, job_name)

    with SessionLocal() as db:

        scheduler.handle_failure(
            db,
            job_id,
            execution_id,
            error.value
        )

        job = db.get(Job, job_id)
        execution = db.get(JobExecution, execution_id)

        assert job.status == "FAILED"
        assert execution.status == "TIMEOUT"
        
        
def test_finalization_retry(monkeypatch):

    create_job()

    with SessionLocal() as db:

        job_id, _, execution_id = (
            scheduler.claim_job(db)
        )

    original_handle_success = scheduler.handle_success

    attempts = []

    def temporary_failure(db, job_id, execution_id):

        attempts.append(1)

        if len(attempts) == 1:

            raise SQLAlchemyError(
                "Simulated database failure"
            )

        return original_handle_success(
            db, job_id, execution_id
        )

    monkeypatch.setattr(
        scheduler,
        "handle_success",
        temporary_failure
    )

    monkeypatch.setattr(
        scheduler,
        "FINALIZATION_RETRY_DELAY",
        0
    )

    assert scheduler.finalize_job(
        job_id, execution_id
    )

    assert len(attempts) == 2

    with SessionLocal() as db:

        job = db.get(Job, job_id)

        assert job.status == "COMPLETED"

        execution_count = db.query(
            JobExecution
        ).filter(
            JobExecution.job_id == job_id
        ).count()

        assert execution_count == 1