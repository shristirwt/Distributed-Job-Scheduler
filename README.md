# Distributed Job Scheduler

A distributed backend job scheduling system built using **FastAPI, PostgreSQL, and SQLAlchemy** that allows users to schedule, execute, manage, and monitor jobs across multiple independent worker processes.

The system uses PostgreSQL for persistent job storage, worker coordination, concurrency control, execution tracking, and worker heartbeat monitoring. It also supports automatic recovery of eligible abandoned jobs, execution-level ownership safeguards, process-isolated task timeouts, and UTC-based scheduling.

## Features

### Job Management

- Create one-time and recurring jobs
- Schedule jobs for a specific date and time
- Update and delete jobs
- Pause and resume scheduled jobs
- Configurable recurring execution intervals
- Paginated job listing
- Job input validation
- Timezone-aware scheduling with UTC timestamps

### Distributed Job Execution

- Independent API server and worker processes
- Support for multiple concurrent workers
- Unique worker identification
- Atomic job claiming and execution tracking
- PostgreSQL row-level locking
- Concurrent job claiming using `FOR UPDATE SKIP LOCKED`
- Protection against concurrent modification of running jobs

### Reliability and Fault Tolerance

- Configurable retry limits
- Automatic retries with exponential backoff
- Exception handling and error logging
- Scheduler recovery from temporary database errors
- Graceful worker shutdown
- Automatic database schema initialization
- Foreign key constraints and cascading deletion
- Automatic detection and recovery of eligible abandoned jobs
- Execution ownership tokens to reject stale updates
- Configurable task execution timeouts using child processes
- Retry-aware handling of failed, timed-out, and interrupted executions

### Monitoring

- Job execution history
- Worker registration
- Periodic worker heartbeats
- Online, offline, and stopped worker detection
- Scheduler status monitoring
- Abandoned job monitoring and execution attempt tracking
- Application and database health checks

### API

- RESTful APIs
- Automatically generated Swagger documentation
- Interactive API testing through Swagger UI

## Tech Stack

| Technology | Purpose |
|------------|---------|
| Python | Backend programming |
| FastAPI | REST API framework |
| PostgreSQL | Persistent storage and worker coordination |
| SQLAlchemy | Object-relational mapping |
| Pydantic | Request validation |
| Uvicorn | ASGI server |
| Python Threading | Worker heartbeat management |
| Python Subprocess | Task process isolation and timeout enforcement |
| Git & GitHub | Version control |

## System Architecture

```text
                          Client
                            |
                            v
                    FastAPI REST API
                            |
                            v
                 +----------------------+
                 |      PostgreSQL      |
                 | Jobs                 |
                 | Execution History    |
                 | Worker Heartbeats    |
                 +----------------------+
                    ^        ^        ^
                    |        |        |
                 Worker A Worker B Worker C
                    |        |        |
                    v        v        v
                  Child    Child    Child
                  Task     Task     Task
```

Each worker coordinates job claims, execution results, heartbeats,
and recovery through PostgreSQL. Each task runs in its own child
process with a configurable timeout.

The API server and workers run as independent processes.

The API manages job creation, modification, and monitoring, while
workers independently claim and execute scheduled jobs.

PostgreSQL acts as the shared coordination layer between the API
server and multiple workers.

## Main Components

### FastAPI Server

Provides REST endpoints for managing jobs, monitoring workers,
retrieving execution history, and checking system health.

### PostgreSQL

Stores job configurations, execution records, and worker
information. It also provides row-level locking for coordinating
multiple workers.

### Scheduler and Workers

Workers continuously check for jobs whose scheduled execution
time has arrived.

Each worker has a unique identifier generated using the machine
hostname, process ID, and UUID.

Multiple workers can run independently and safely claim different
scheduled jobs from the shared database. Each worker currently
executes one task at a time; multiple workers provide concurrency
across the system.

### Task Registry

The task registry contains predefined task functions that can
be executed by workers.

Currently available demonstration tasks include:

- `generate_report`
- `send_email`
- `backup_database`

These tasks currently demonstrate execution through logging.
The scheduler launches `task_runner.py` in a child process, which
looks up the requested function in the task registry and executes
it. The scheduler handles exit codes, timeouts, and retries.

### Execution Tracking

Every job execution generates a separate execution record containing
its start time, finish time, execution status, and worker ID.

### Worker Heartbeat Mechanism

Each worker periodically updates its last heartbeat timestamp
in PostgreSQL.

A separate heartbeat thread allows heartbeat updates to continue
while the worker is executing a job.

Worker activity is determined using the configured heartbeat
timeout.

## Database Design

The system uses three main database tables.

### `jobs`

Stores scheduled job configurations and current job states.

| Column | Description |
|--------|-------------|
| id | Unique job identifier |
| name | Name of the task |
| run_at | Timezone-aware scheduled execution time, read in UTC |
| recurring | Whether the job is recurring |
| interval_seconds | Recurring execution interval |
| status | Current job status |
| max_retries | Maximum allowed retries |
| retry_count | Current retry count |
| active_execution_id | Current execution ownership token; NULL when inactive |

### `job_execution`

Stores the execution history of individual jobs.

| Column | Description |
|--------|-------------|
| id | Unique execution identifier |
| job_id | Foreign key referencing the job |
| worker_id | Worker responsible for the execution (nullable for legacy records) |
| started_at | Execution start time in UTC |
| finished_at | Completion, failure, timeout, or abandonment recording time in UTC |
| status | Execution status |

The foreign key uses `ON DELETE CASCADE` to ensure execution
records are automatically removed when their parent job is deleted.

The `job_id` column is indexed for efficient execution history
retrieval.

### `workers`

Stores worker registration and heartbeat information.

| Column | Description |
|--------|-------------|
| worker_id | Unique worker identifier |
| hostname | Machine running the worker |
| pid | Worker process ID |
| started_at | Worker startup time |
| last_heartbeat | Last recorded heartbeat |
| status | Stored worker lifecycle status |

### Database Relationships

```text
jobs
  |
  | 1
  |
  | N
  v
job_execution
  |
  | Worker identification
  v
workers
```

A job can have multiple execution records, particularly when
it is recurring or retried. The active execution ID on the
job acts as an application-managed ownership token. Worker
identifiers associate execution history with registered workers.

## Job Lifecycle

The system supports the following job statuses:

| Status | Description |
|--------|-------------|
| SCHEDULED | Waiting for execution |
| RUNNING | Currently being executed |
| COMPLETED | Successfully completed |
| FAILED | Failed after exhausting retries |
| PAUSED | Temporarily disabled |

### Execution Statuses

Each execution attempt is tracked separately from the parent job.

| Status | Description |
|--------|-------------|
| RUNNING | Execution attempt is in progress |
| SUCCESS | Task completed successfully |
| FAILED | Task raised an error or exited unsuccessfully |
| TIMEOUT | Task subprocess exceeded its execution timeout |
| ABANDONED | Interrupted execution was recovered after worker unavailability |

### One-Time Job Execution

```text
Create Job
    |
    v
SCHEDULED
    |
    v
Worker Claims Job
    |
    v
RUNNING
    |
    +-------> COMPLETED
    |
    +-------> Failure / Timeout / Abandonment
                  |
                  +-------> Retry Available
                  |              |
                  |              v
                  |          SCHEDULED
                  |
                  +-------> FAILED
```

### Recurring Job Execution

```text
Create Recurring Job
        |
        v
    SCHEDULED
        |
        v
      RUNNING
        |
        v
Successful Execution
        |
        v
Calculate Next Run Time
        |
        v
    SCHEDULED
```

After successful execution, recurring jobs are scheduled again
using the completion time plus their configured interval.

## Concurrency Control

The system uses PostgreSQL row-level locking with:

```sql
FOR UPDATE SKIP LOCKED
```

When multiple workers attempt to claim scheduled jobs:

1. A worker locks an available job.
2. Other workers skip the locked job.
3. The selected job is marked as `RUNNING`.
4. An execution record is created.
5. Its ID is assigned as the job's active execution ownership token.
6. All three changes are committed in a single database transaction.
7. The worker executes the task in a child process.
8. The worker verifies ownership under a row lock before recording
   the result and clearing the active execution token.

This prevents multiple workers from simultaneously claiming
the same scheduled job during normal operation.

API operations also use row-level locking and status validation
to prevent concurrent updates or deletion of running jobs.

## Retry Mechanism

Failed, timed-out, and eligible abandoned job executions can be
automatically retried using exponential backoff.

The retry delay is calculated as:

```text
Retry Delay = Base Delay × 2^(Retry Count - 1)
```

For a base delay of five seconds:

| Retry Attempt | Delay |
|---------------|-------|
| 1 | 5 seconds |
| 2 | 10 seconds |
| 3 | 20 seconds |
| 4 | 40 seconds |

The `max_retries` field specifies the maximum number of additional
attempts after the initial execution. When a failed, timed-out, or
abandoned attempt has no retries remaining, the job is marked
as `FAILED`. A successful execution resets the retry count.

## Worker Monitoring

Workers send periodic heartbeat updates to PostgreSQL.

The monitoring API calculates worker availability using the
last heartbeat timestamp.

| Status | Description |
|--------|-------------|
| ONLINE | Worker is sending regular heartbeats |
| STOPPED | Worker was shut down gracefully |
| OFFLINE | Worker heartbeat has exceeded the timeout |

Worker heartbeat timestamps are generated using the database clock.

An offline status indicates that a worker is no longer responding.
It does not conclusively prove a crash, since network failures can
also interrupt heartbeats. Eligible interrupted jobs can now be
detected and recovered automatically.

## Crash Recovery and Fault Tolerance

The scheduler automatically detects abandoned jobs by monitoring
worker heartbeats and associated execution records.

### Recovery Mechanism

1. Detect running jobs with expired worker heartbeats, stopped workers,
   or missing execution/worker information.
2. Lock an eligible job and recheck its active execution token.
3. Lock the associated execution and worker records, then verify again
   that the worker has stopped or its heartbeat has expired.
4. Record the interrupted execution as `ABANDONED`.
5. Clear its active execution ownership token.
6. Reschedule the job with exponential backoff if retries remain,
   or mark it as `FAILED` otherwise.

Recovery is checked before job claiming and uses transactional
row-level locking to coordinate multiple recovery workers.
Detected jobs with missing ownership or worker information remain
flagged for manual inspection instead of being recovered automatically.

### Job Ownership

Each running job maintains an active execution ID that acts
as an ownership token.

Before finalizing a job, a worker verifies that the job is still
running, the execution ID matches its active ownership token,
the execution belongs to that worker, and the attempt is still
running.

This fencing mechanism prevents outdated workers from overwriting
the database state of a recovered or reassigned job. It does not
guarantee exactly-once execution of external task side effects.

### Task Execution Timeouts

Tasks execute in separate child processes using Python's
subprocess module.

Each task has a configurable timeout through `TASK_TIMEOUT`.
The worker uses `subprocess.run()` to execute the registered task.
If its timeout expires, the child process is terminated and the
execution is recorded as `TIMEOUT`.

Failed and timed-out tasks follow the configured retry policy.
The worker remains available to process subsequent jobs.

### UTC Timestamp Management

- Timezone-aware job and execution timestamp columns
- UTC PostgreSQL connection sessions
- PostgreSQL clock used for job claiming, completion, retries, and recovery
- Consistent scheduling across different worker time zones
- Validation of timezone-aware API inputs using Pydantic

The API accepts ISO 8601 timestamps with an explicit UTC offset
or the UTC suffix `Z`. Inputs without timezone information are
rejected.

## Project Structure

```text
Distributed-Job-Scheduler/
│
├── main.py
├── scheduler.py
├── recovery.py
├── task_runner.py
├── database.py
├── models.py
├── tasks.py
├── config.py
├── requirements.txt
├── .env.example
├── .gitignore
├── README.md
│
├── tests/
│   └── test_health.py
│
└── docs/
    ├── api.md
    └── architecture.jpg
```

| File | Purpose |
|------|---------|
| `main.py` | FastAPI application and REST endpoints |
| `scheduler.py` | Worker execution, ownership validation, heartbeat management, and timeouts |
| `recovery.py` | Abandoned job detection and transactional recovery |
| `task_runner.py` | Child-process execution of registered tasks |
| `database.py` | Database connection and initialization |
| `models.py` | SQLAlchemy database models |
| `tasks.py` | Available task functions |
| `config.py` | Application configuration |
| `requirements.txt` | Python dependencies |
| `.env.example` | Example environment configuration |

## API Endpoints

### Job Management

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/jobs` | Create a new job |
| GET | `/jobs` | Retrieve jobs with pagination |
| GET | `/jobs/{job_id}` | Retrieve a specific job |
| PUT | `/jobs/{job_id}` | Update a job |
| DELETE | `/jobs/{job_id}` | Delete a job |
| PUT | `/jobs/{job_id}/pause` | Pause a scheduled job |
| PUT | `/jobs/{job_id}/resume` | Resume a paused job |
| GET | `/jobs/{job_id}/executions` | Retrieve execution history |

### Worker and System Monitoring

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/workers` | Retrieve workers and their statuses |
| GET | `/scheduler/status` | Retrieve scheduler availability |
| GET | `/health` | Check application and database health |
| GET | `/recovery/abandoned-jobs` | Identify potentially abandoned running jobs |

### Other Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/` | Application information |
| GET | `/tasks` | Retrieve available tasks |

## Getting Started

### Prerequisites

- Python
- PostgreSQL
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/shristirwt/Distributed-Job-Scheduler.git
cd Distributed-Job-Scheduler
```

### 2. Create a Virtual Environment

```powershell
python -m venv venv
```

Activate the environment on Windows:

```powershell
.\venv\Scripts\activate
```

On Linux or macOS:

```bash
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure PostgreSQL

Create a PostgreSQL database:

```sql
CREATE DATABASE job_scheduler;
```

Create a `.env` file using `.env.example` as a reference.

On Windows:

```powershell
Copy-Item .env.example .env
```

Configure the database URL with your PostgreSQL credentials.

```env
DATABASE_URL="postgresql://postgres:YOUR_PASSWORD@localhost:5432/job_scheduler"

SCHEDULER_INTERVAL=5
RETRY_BASE_DELAY=5
TASK_TIMEOUT=30
HEARTBEAT_INTERVAL=5
WORKER_TIMEOUT=20
```

| Variable | Description |
|----------|-------------|
| DATABASE_URL | PostgreSQL connection URL |
| SCHEDULER_INTERVAL | Polling interval (seconds) |
| RETRY_BASE_DELAY | Initial retry delay (seconds) |
| TASK_TIMEOUT | Maximum subprocess wait time per task attempt (seconds) |
| HEARTBEAT_INTERVAL | Worker heartbeat interval (seconds) |
| WORKER_TIMEOUT | Heartbeat expiration threshold (seconds) |

Set `WORKER_TIMEOUT` comfortably above `HEARTBEAT_INTERVAL`.
Use a positive value for `TASK_TIMEOUT`.

Never commit the actual `.env` file or database credentials
to GitHub.

### 5. Start the API Server

Open a terminal and run:

```bash
uvicorn main:app --reload
```

The application automatically creates missing database tables
during startup.

Existing database schema changes require separate migrations;
`create_all()` does not alter existing tables.

When upgrading an older installation, back up the database and
apply the required schema changes before starting the updated
API or workers. The Phase 3 changes include timezone-aware
`jobs.run_at` and execution timestamp columns, as well as
`jobs.active_execution_id`. Legacy naive timestamps must be
converted using their original time zone rather than assumed UTC.
Existing running jobs with exactly one active execution may require
an ownership-token backfill.

The API server will be available at:

```text
http://127.0.0.1:8000
```

### 6. Start the Worker

Open a separate terminal, activate the virtual environment,
and execute:

```bash
python scheduler.py
```

### 7. Start Additional Workers

To run multiple workers, open additional terminals and execute:

```bash
python scheduler.py
```

Each worker will generate its own unique identifier, register
itself in PostgreSQL, and independently claim scheduled jobs.

## Interactive API Documentation

FastAPI provides automatically generated API documentation.

### Swagger UI

```text
http://127.0.0.1:8000/docs
```

### ReDoc

```text
http://127.0.0.1:8000/redoc
```

## Example API Requests

### Create a One-Time Job

**POST /jobs**

```json
{
    "name": "generate_report",
    "run_at": "2027-01-01T10:00:00Z",
    "recurring": false,
    "max_retries": 3
}
```

### Create a Recurring Job

**POST /jobs**

```json
{
    "name": "generate_report",
    "run_at": "2027-01-01T10:00:00Z",
    "recurring": true,
    "interval_seconds": 60,
    "max_retries": 3
}
```

Adjust the scheduled time according to your requirements.

Use a timezone-aware timestamp such as
`2027-01-01T10:00:00Z` (UTC), or an equivalent timestamp with an
explicit offset such as `2027-01-01T15:30:00+05:30`.
The two values describe the same instant.
A timestamp without timezone information receives a 422
validation response.

Choose a future scheduled time for a delayed execution,
or a past time for an immediately eligible job.

### Retrieve Execution History

**GET /jobs/{job_id}/executions**

Example response:

```json
{
    "job_id": 1,
    "executions": [
        {
            "id": 1,
            "worker_id": "DESKTOP-1234-worker-uuid",
            "started_at": "2027-01-01T10:00:00+00:00",
            "finished_at": "2027-01-01T10:00:01+00:00",
            "status": "SUCCESS"
        }
    ]
}
```

### Detect Abandoned Jobs

**GET /recovery/abandoned-jobs**

Example response before recovery:

```json
{
    "total_abandoned_jobs": 1,
    "jobs": [
        {
            "job_id": 15,
            "name": "generate_report",
            "status": "RUNNING",
            "execution_id": 10,
            "worker_id": "DESKTOP-1234-worker-uuid",
            "last_heartbeat": "2027-01-01T10:00:05+00:00",
            "reason": "HEARTBEAT_EXPIRED"
        }
    ]
}
```

This read-only endpoint reports potentially abandoned jobs.
Eligible jobs are recovered automatically by workers.

### Monitor Scheduler Status

**GET /scheduler/status**

Example response:

```json
{
    "scheduler": "running",
    "mode": "external",
    "active_workers": 2
}
```

### Health Check

**GET /health**

Example response:

```json
{
    "application": "running",
    "database": "running",
    "scheduler": "running",
    "scheduler_mode": "external",
    "active_workers": 2
}
```

## Testing

The following functionalities have been manually tested
using Swagger UI, PostgreSQL, and multiple worker processes:

- Job creation and execution
- Recurring job scheduling
- Job execution history
- Pause and resume operations
- Atomic job claiming
- Protection against modification of running jobs
- Foreign key constraints and cascading deletion
- Automatic database table initialization
- Scheduler recovery from simulated database errors
- Independent API and worker execution
- Concurrent job claiming by multiple workers
- Unique worker identification
- Periodic heartbeat updates
- Graceful worker shutdown
- Offline worker detection
- Timezone-aware request validation and UTC execution timestamps
- Abandoned job detection after a worker crash
- Ownership-token assignment and stale completion rejection
- Automatic recovery of eligible abandoned jobs
- Task timeout enforcement and timeout-aware retries

A basic health endpoint test is included in `tests/test_health.py`.
Broader automated unit, integration, concurrency, and failure
recovery testing is planned.

## Development Roadmap

### Phase 1 — Backend Reliability

- [x] Atomic job claiming
- [x] Atomic execution tracking
- [x] Concurrent modification protection
- [x] Database referential integrity
- [x] Scheduler fault tolerance
- [x] Automatic database initialization

### Phase 2 — Distributed Worker Architecture

- [x] Independent API and worker processes
- [x] Unique worker identification
- [x] Concurrent job claiming
- [x] Worker registration and heartbeats
- [x] Live worker monitoring

### Phase 3 — Crash Recovery and Task Timeouts

- [x] Standardized UTC timestamps
- [x] Abandoned job detection
- [x] Automatic job recovery
- [x] Job ownership and recovery safeguards
- [x] Task execution timeouts
- [x] Interrupted job retry handling

### Phase 4 — Job Priorities and Concurrency

- [ ] Priority-based job scheduling
- [ ] Concurrent task execution within workers
- [ ] Configurable worker concurrency limits

### Phase 5 — Metrics and Monitoring

- [ ] Execution performance metrics
- [ ] Job statistics
- [ ] Worker performance monitoring

### Phase 6 — Monitoring Dashboard

- [ ] Web-based job management dashboard
- [ ] Worker status visualization
- [ ] Execution history visualization

### Phase 7 — Automated Testing

- [ ] Unit testing
- [ ] Integration testing
- [ ] Concurrent execution testing
- [ ] Failure recovery testing

### Phase 8 — Deployment

- [ ] Docker containerization
- [ ] Docker Compose configuration

### Phase 9 — Final Documentation

- [ ] Detailed architecture documentation
- [ ] Complete API documentation
- [ ] Deployment instructions

## Distributed System Concepts Demonstrated

- Distributed worker architecture
- Horizontal scalability
- Task scheduling
- Concurrency control
- Pessimistic locking
- Race condition prevention
- Atomic database transactions
- Exponential backoff
- Fault tolerance
- Heartbeat-based monitoring
- Crash recovery and fencing
- Child-process isolation and timeout handling
- Timezone-aware distributed scheduling
- Graceful shutdown
- Database referential integrity
- Separation of concerns

## Current Limitations

- External task side effects are not guaranteed to execute exactly once.
  Tasks should be designed to be idempotent where possible.
- A forcefully terminated worker may leave its child process
  running; full process-tree cleanup is not guaranteed.
- Recovery checks may be delayed while all workers are busy.
- Jobs with missing execution or worker information require manual
  inspection.
- Each worker currently executes one task at a time.
- Existing database schema changes require manual migrations.
- Authentication and authorization are not currently implemented.
- The system is intended for development and learning rather
  than production deployment.

## Author

**Shristi Rawat**

B.Tech Computer Science and Engineering
(Artificial Intelligence and Data Science)

Graphic Era University

GitHub: [shristirwt](https://github.com/shristirwt)

---

If you find this project useful, consider giving the repository
a star.
