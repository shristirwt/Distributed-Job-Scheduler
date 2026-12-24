# Distributed Job Scheduler

A backend job scheduling system built with **FastAPI, PostgreSQL, and SQLAlchemy** that schedules, executes, and monitors jobs across multiple independent worker processes.

The project demonstrates distributed task execution, database concurrency control, fault tolerance, automatic retries, and worker crash recovery without requiring a separate message broker. PostgreSQL serves as both the persistent job store and the coordination layer.

## Features

- Schedule one-time and recurring jobs using timezone-aware timestamps.
- Create, update, delete, pause, resume, and list jobs.
- Execute jobs concurrently across independent workers using PostgreSQL row-level locking.
- Maintain execution history with worker IDs, timestamps, and attempt statuses.
- Automatically retry failed jobs using exponential backoff.
- Detect unavailable workers through periodic heartbeats and recover eligible abandoned jobs.
- Reject stale execution updates using execution ownership tokens.
- Run tasks in child processes with configurable execution timeouts.
- Monitor workers, scheduler availability, abandoned jobs, and database health through REST endpoints.
- Generate CSV reports containing job status counts.
- Validate API and scheduler behaviour with 21 automated pytest tests.

## Tech Stack

| Technology | Purpose |
|---|---|
| Python | Backend development |
| FastAPI | REST API |
| PostgreSQL | Persistent storage and distributed worker coordination |
| SQLAlchemy | ORM, transactions, and row-level locking |
| Pydantic | Request validation |
| Uvicorn | ASGI server |
| Threading and subprocess | Worker heartbeats and isolated task execution |
| pytest | Automated testing |
| Git and GitHub | Version control |

## System Architecture

```mermaid
flowchart TD
    Client[Client / Swagger UI] --> API[FastAPI REST API]
    API <--> DB[(PostgreSQL)]
    DB <--> W1[Worker 1]
    DB <--> W2[Worker 2]
    DB <--> W3[Worker N]
    W1 --> T1[Task subprocess]
    W2 --> T2[Task subprocess]
    W3 --> T3[Task subprocess]
```

The API and workers run as separate processes:

- **API:** Accepts requests, validates job configurations, and exposes job and worker information.
- **PostgreSQL:** Stores scheduled jobs, execution history, worker identities, and heartbeats.
- **Workers:** Independently claim due jobs, execute tasks, record outcomes, and recover eligible abandoned executions.
- **Task runner:** The scheduler launches `python -m worker.task_runner <task_name>` from the project root to execute the registered task in a child process.

Each worker executes one task at a time. Multiple workers provide concurrent execution without requiring a central scheduler process.

## How It Works

### 1. Atomic job claiming

Workers select jobs whose status is `SCHEDULED` and whose scheduled time has arrived. Jobs are ordered by scheduled time and ID.

PostgreSQL's `FOR UPDATE SKIP LOCKED` allows workers to skip rows claimed by other transactions and select different jobs.

In one transaction, the worker marks the job as `RUNNING`, creates an execution record, assigns the active execution ID, and commits the claim. The task then runs outside the claiming transaction.

### 2. Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> SCHEDULED
    SCHEDULED --> RUNNING: Worker claims due job
    SCHEDULED --> PAUSED: Pause
    PAUSED --> SCHEDULED: Resume
    RUNNING --> COMPLETED: One-time success
    RUNNING --> SCHEDULED: Recurring success or retry available
    RUNNING --> FAILED: Failure with no retries remaining
```

For recurring jobs, the next execution time is calculated from successful completion time plus the configured interval. Successful execution resets the retry counter.

### 3. Retries and timeouts

Failed, timed-out, and eligible abandoned executions consume the job's retry allowance. The retry delay grows exponentially:

```text
delay = RETRY_BASE_DELAY × 2^(retry_count - 1)
```

For a base delay of 5 seconds, the first three retries are scheduled after 5, 10, and 20 seconds respectively. A job with `max_retries = 0` is not retried.

Tasks run in child processes and are subject to `TASK_TIMEOUT`. Once retries are exhausted, the job becomes `FAILED`.

### 4. Worker monitoring and crash recovery

Every worker has a unique ID derived from its hostname, process ID, and UUID. A separate heartbeat thread periodically updates its database record.

If a registered worker stops or its heartbeat expires, another worker can recover an eligible abandoned execution. Recovery rechecks the worker's state and execution ownership under database locks, records the attempt as `ABANDONED`, and either schedules a retry or marks the job as failed.

The active execution ID acts as an ownership token. A worker cannot finalize an execution that is no longer the job's active attempt. Temporary database errors during finalization are retried using fresh sessions; if finalization cannot be safely completed, the worker stops so recovery can handle the job.

The system uses retry-based execution. A task may execute more than once, and retries can be exhausted; exactly-once execution is not guaranteed. Tasks should be designed to be idempotent where necessary.

## Database Design

| Table | Key fields |
|---|---|
| `jobs` | ID, name, scheduled time, recurrence interval, recurring flag, status, retry count, maximum retries, active execution ID |
| `job_execution` | Execution ID, job ID, worker ID, start time, finish time, status |
| `workers` | Worker ID, hostname, PID, start time, last heartbeat, status |

One job can have many execution records. The `job_execution.job_id` foreign key references `jobs.id` with cascading deletion.

**Job statuses:** `SCHEDULED`, `RUNNING`, `COMPLETED`, `FAILED`, `PAUSED`.

**Execution statuses:** `RUNNING`, `SUCCESS`, `FAILED`, `TIMEOUT`, `ABANDONED`.

**Worker statuses:** `ONLINE`, `OFFLINE`, `STOPPED`. Offline status is derived from the last heartbeat.

Scheduling and execution timestamps are timezone-aware and handled in UTC.

## Project Structure

```text
Distributed-Job-Scheduler/
├── app/
│   ├── __init__.py
│   ├── main.py             # FastAPI routes and application lifecycle
│   ├── config.py           # Environment-based configuration
│   ├── database.py         # Database connection and session management
│   └── models.py           # SQLAlchemy database models
├── worker/
│   ├── __init__.py
│   ├── scheduler.py        # Job claiming, execution, retries, heartbeats
│   ├── recovery.py         # Abandoned job detection and recovery
│   ├── task_runner.py      # Child-process task entry point
│   └── tasks.py            # Registered tasks and CSV report generation
├── tests/
│   ├── conftest.py        # Test database and fixtures
│   ├── test_health.py
│   ├── test_api.py
│   ├── test_scheduler.py
│   └── test_recovery.py
├── docs/
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

- `app/`: API, database models, database sessions, and configuration.
- `worker/`: Independent scheduler processes, task execution, and crash recovery.
- `tests/`: Automated API, scheduler, concurrency, and recovery tests.
- `docs/`: Additional project documentation.

The local `.env`, `venv/`, and generated `reports/` are excluded from version control.

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| POST | `/jobs` | Create a job |
| GET | `/jobs` | List jobs with pagination (`skip`, `limit`) |
| GET | `/jobs/{job_id}` | Retrieve a job |
| PUT | `/jobs/{job_id}` | Update a job |
| DELETE | `/jobs/{job_id}` | Delete a job and its execution history |
| PUT | `/jobs/{job_id}/pause` | Pause a scheduled job |
| PUT | `/jobs/{job_id}/resume` | Resume a paused job |
| GET | `/jobs/{job_id}/executions` | Retrieve execution history |
| GET | `/tasks` | List registered tasks |
| GET | `/workers` | List workers and their statuses |
| GET | `/scheduler/status` | Check scheduler availability |
| GET | `/recovery/abandoned-jobs` | Identify potentially abandoned jobs |
| GET | `/health` | Check application and database health |
| GET | `/` | Application root |

Running jobs cannot be updated or deleted. Invalid job configurations are rejected through request validation, and unknown tasks cannot be scheduled.

## Getting Started

### Prerequisites

- Python 3 (developed with Python 3.13)
- PostgreSQL installed and running
- Git

### 1. Clone the repository

```bash
git clone https://github.com/shristirwt/Distributed-Job-Scheduler.git
cd Distributed-Job-Scheduler
```

### 2. Create a virtual environment

```powershell
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
```

On Linux or macOS, activate the environment with `source venv/bin/activate` instead.

### 3. Configure PostgreSQL

Create a database using pgAdmin or psql while connected to an existing database such as `postgres`:

```sql
CREATE DATABASE job_scheduler;
```

Copy the example configuration to `.env`:

```powershell
Copy-Item .env.example .env
```

Update `.env` with your PostgreSQL credentials:

```dotenv
DATABASE_URL="postgresql://postgres:YOUR_PASSWORD@localhost:5432/job_scheduler"

SCHEDULER_INTERVAL=5
RETRY_BASE_DELAY=5
TASK_TIMEOUT=30
HEARTBEAT_INTERVAL=5
WORKER_TIMEOUT=20
REPORT_DIR=reports
```

| Variable | Description |
|---|---|
| `DATABASE_URL` | PostgreSQL connection URL |
| `SCHEDULER_INTERVAL` | Worker polling interval in seconds |
| `RETRY_BASE_DELAY` | Base retry delay in seconds |
| `TASK_TIMEOUT` | Maximum wait time for a task subprocess in seconds |
| `HEARTBEAT_INTERVAL` | Heartbeat update interval in seconds |
| `WORKER_TIMEOUT` | Heartbeat expiration threshold in seconds |
| `REPORT_DIR` | Directory for generated CSV reports |

Use positive timing values and keep `WORKER_TIMEOUT` comfortably above `HEARTBEAT_INTERVAL`. URL-encode special characters in database passwords. Never commit the real `.env` file.

### 4. Start the API server

From the project root, with the virtual environment activated, run:

```powershell
uvicorn app.main:app --reload
```

Missing database tables are created during API startup. For an existing database with an older schema, apply the necessary schema changes first; automatic table creation does not migrate existing tables.

### 5. Start the workers

Open a separate terminal in the project directory, activate the virtual environment, and run:

```powershell
python -m worker.scheduler
```

Repeat this command in another terminal to start a second independent worker. Keep the API and worker terminals running during the demonstration.

### 6. Open the API documentation

- Swagger UI: [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)
- ReDoc: [http://127.0.0.1:8000/redoc](http://127.0.0.1:8000/redoc)

## Example Usage

### Schedule a job

Send a `POST /jobs` request using Swagger UI:

```json
{
  "name": "generate_report",
  "run_at": "2026-12-19T10:00:00Z",
  "recurring": false,
  "max_retries": 2
}
```

The example uses an already elapsed time for an immediately eligible job when tested after that timestamp. For a future job, replace `run_at` with a future timestamp. Provide a timezone offset or `Z` (UTC).

To schedule a recurring job, set `recurring` to `true` and add `"interval_seconds": 30`.

### Available tasks

| Task | Behaviour |
|---|---|
| `generate_report` | Queries PostgreSQL and writes a CSV report of job status counts |
| `send_email` | Simulates email sending through logging |
| `backup_database` | Simulates database backup through logging |

The report is saved in `REPORT_DIR` (default: `reports/`). It includes a UTC generation timestamp, per-status counts, and a total. Email and backup tasks are demonstration placeholders; they do not send real emails or create database backups.

### Monitor execution

1. Call `GET /jobs/{job_id}` to inspect the job's current status.
2. Call `GET /jobs/{job_id}/executions` to inspect execution attempts and worker IDs.
3. Call `GET /workers` to verify that both workers are online.
4. Call `GET /scheduler/status` and `GET /health` to monitor availability.

## Testing

The automated tests use a separate PostgreSQL database to avoid modifying application data.

Create the test database:

```sql
CREATE DATABASE job_scheduler_pytest;
```

Add the dedicated test connection to `.env`:

```dotenv
TEST_DATABASE_URL="postgresql://postgres:YOUR_PASSWORD@localhost:5432/job_scheduler_pytest"
```

Stop the running API and workers, keep PostgreSQL running, and activate the virtual environment:

```powershell
python -m pytest -v
```

The test fixtures reset the test tables between tests and must not be pointed at the application database.

| Test area | Coverage |
|---|---|
| API and health checks (10 tests) | Job management, pagination, input and task name validation, health checks |
| Scheduler (6 tests) | Claiming due jobs, successful execution and CSV generation, recurrence, retries, timeouts, finalization retry |
| Distributed execution and recovery (5 tests) | Concurrent claims, locked-row handling, heartbeat-based recovery, retry exhaustion, stale execution protection |

**Latest local test result: 21 tests passed after the package restructuring.**

Manual testing also included multiple simultaneous workers, execution history, abandoned job detection and recovery, and successful worker execution using the new package structure.

## Current Scope and Limitations

- This project is a locally runnable backend system, not a production deployment.
- PostgreSQL is the shared coordination dependency and a potential single point of failure.
- Retries and crash recovery can repeat task side effects; exactly-once execution is not guaranteed.
- Automatic recovery handles eligible executions with verifiable ownership and worker state; inconsistent records may require manual investigation.
- Authentication, authorization, database migration tooling, and production-scale performance testing are outside the current scope.

## Concepts Demonstrated

- REST API design and input validation
- Relational database modelling and referential integrity
- Transactions, row-level locking, and concurrency control
- Distributed worker coordination and process isolation
- Exponential backoff, heartbeats, and crash recovery
- Execution ownership and stale-update prevention
- Automated integration testing with PostgreSQL