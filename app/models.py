from sqlalchemy import DateTime, Boolean, Integer, Column, String, ForeignKey, func
from app.database import base

class Job(base):
    __tablename__ = "jobs"
    
    id = Column(Integer, primary_key=True, index=True)
    active_execution_id = Column(
        Integer,
        nullable=True
    )
    name = Column(String(100), nullable=False)
    run_at = Column(DateTime(timezone=True), nullable=False)
    recurring = Column(Boolean, default=False)
    interval_seconds = Column(Integer, nullable=True)
    status = Column(String(20), default="SCHEDULED")
    max_retries = Column(Integer, default=0)
    retry_count = Column(Integer, default=0)
    
class JobExecution(base):
    __tablename__ = "job_execution"

    id = Column(Integer, primary_key=True, index=True)

    job_id = Column(
        Integer,
        ForeignKey(
            "jobs.id",
            ondelete="CASCADE",
            name="fk_job_execution_job_id"
        ),
        nullable=False,
        index=True
    )
    
    worker_id = Column(String(160), nullable=True)

    started_at = Column(DateTime(timezone=True), nullable=False)
    finished_at = Column(DateTime(timezone=True))
    status = Column(String(20), default="RUNNING")



class Worker(base):
    __tablename__ = "workers"

    worker_id = Column(
        String(160),
        primary_key=True
    )

    hostname = Column(String(255), nullable=False)

    pid = Column(Integer, nullable=False)

    started_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False
    )

    last_heartbeat = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False
    )

    status = Column(
        String(20),
        default="ONLINE",
        nullable=False
    )