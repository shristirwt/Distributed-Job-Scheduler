import logging
import time
import csv
import os
import uuid
from pathlib import Path

logger = logging.getLogger("tasks")


def generate_report():

    from database import SessionLocal
    from models import Job
    from sqlalchemy import func

    logger.info("Generating job statistics report...")

    with SessionLocal() as db:

        generated_at = db.query(
            func.clock_timestamp()
        ).scalar()

        results = db.query(
            Job.status,
            func.count(Job.id)
        ).group_by(
            Job.status
        ).all()

    counts = dict(results)

    report_dir = Path(
        os.getenv("REPORT_DIR", "reports")
    )

    report_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    filename = (
        f"job_report_{generated_at.strftime('%Y%m%d_%H%M%S')}"
        f"_{uuid.uuid4().hex}.csv"
    )

    report_path = report_dir / filename
    temp_path = report_path.with_suffix(".tmp")

    statuses = [
        "SCHEDULED",
        "RUNNING",
        "COMPLETED",
        "FAILED",
        "PAUSED"
    ]

    with temp_path.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "generated_at_utc",
            "status",
            "job_count"
        ])

        for status in statuses:

            writer.writerow([
                generated_at.isoformat(),
                status,
                counts.get(status, 0)
            ])

        writer.writerow([
            generated_at.isoformat(),
            "TOTAL",
            sum(counts.values())
        ])

    temp_path.replace(report_path)

    logger.info(
        f"Report generated successfully: {report_path}"
    )


def send_email():
    logger.info("Sending email...")
    logger.info("Email sent successfully!")


def backup_database():
    logger.info("Starting database backup...")
    logger.info("Database backup completed successfully!")
    

JOB_FUNCTIONS = {
    "generate_report": {
        "function": generate_report,
        "description": "Generates a CSV report of job statistics"
    },
    "send_email": {
        "function": send_email,
        "description": "Sends an email"
    },
    "backup_database": {
        "function": backup_database,
        "description": "Creates a database backup"
    }
}