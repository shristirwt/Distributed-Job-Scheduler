# Distributed Job Scheduler

A distributed backend job scheduling system built using **FastAPI, PostgreSQL, and SQLAlchemy** that allows users to schedule, execute, manage, and monitor jobs across multiple independent worker processes.

The system uses PostgreSQL for persistent job storage, worker coordination, concurrency control, execution tracking, and worker heartbeat monitoring.

## Features

### Job Management

- Create one-time and recurring jobs
- Schedule jobs for a specific date and time
- Update and delete jobs
- Pause and resume scheduled jobs
- Configurable recurring execution intervals
- Paginated job listing
- Job input validation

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

### Monitoring

- Job execution history
- Worker registration
- Periodic worker heartbeats
- Online, offline, and stopped worker detection
- Scheduler status monitoring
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
| Git & GitHub | Version control |

## System Architecture

```text
                     Client
                       |
                       v
                FastAPI REST API
                       |
                       v
                   PostgreSQL
                       |
          +------------+------------+
          |            |            |
          v            v            v
       Worker A     Worker B     Worker C
          |            |            |
          v            v            v
      Execute Job  Execute Job  Execute Job
          |            |            |
          +------------+------------+
                       |
                       v
               Execution History
```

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
scheduled jobs from the shared database.

### Task Registry

The task registry contains predefined task functions that can
be executed by workers.

Currently available demonstration tasks include:

- `generate_report`
- `send_email`
- `backup_database`

These tasks currently demonstrate execution through logging.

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
| run_at | Scheduled execution time |
| recurring | Whether the job is recurring |
| interval_seconds | Recurring execution interval |
| status | Current job status |
| max_retries | Maximum allowed retries |
| retry_count | Current retry count |

### `job_execution`

Stores the execution history of individual jobs.

| Column | Description |
|--------|-------------|
| id | Unique execution identifier |
| job_id | Foreign key referencing the job |
| worker_id | Worker responsible for the execution |
| started_at | Execution start time |
| finished_at | Execution finish time |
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
it is recurring or retried.

## Job Lifecycle

The system supports the following job statuses:

| Status | Description |
|--------|-------------|
| SCHEDULED | Waiting for execution |
| RUNNING | Currently being executed |
| COMPLETED | Successfully completed |
| FAILED | Failed after exhausting retries |
| PAUSED | Temporarily disabled |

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
    +-------> Failure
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
according to their configured interval.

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
5. Both changes are committed in a single database transaction.
6. The worker executes the task.

This prevents multiple workers from simultaneously claiming
the same scheduled job during normal operation.

API operations also use row-level locking and status validation
to prevent concurrent updates or deletion of running jobs.

## Retry Mechanism

Failed jobs can be automatically retried using exponential backoff.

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

Once the maximum retry limit is reached, the job is marked
as `FAILED`.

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
Automatic recovery of its unfinished jobs is planned for a future
development phase.

## Project Structure

```text
Distributed-Job-Scheduler/
│
├── main.py
├── scheduler.py
├── database.py
├── models.py
├── tasks.py
├── config.py
├── requirements.txt
├── .env.example
├── .gitignore
├── README.md
│
└── docs/
    ├── api.md
    └── architecture.jpg
```

| File | Purpose |
|------|---------|
| `main.py` | FastAPI application and REST endpoints |
| `scheduler.py` | Worker execution and heartbeat management |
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

The `TASK_TIMEOUT` setting is reserved for the planned task
timeout implementation.

Never commit the actual `.env` file or database credentials
to GitHub.

### 5. Start the API Server

Open a terminal and run:

```bash
uvicorn main:app --reload
```

The application automatically creates missing database tables
during startup.

Existing database schema changes require separate migrations.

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
    "run_at": "2026-12-20T10:00:00",
    "recurring": false,
    "max_retries": 3
}
```

### Create a Recurring Job

**POST /jobs**

```json
{
    "name": "generate_report",
    "run_at": "2026-12-20T10:00:00",
    "recurring": true,
    "interval_seconds": 60,
    "max_retries": 3
}
```

Adjust the scheduled time according to your requirements.

Job scheduling currently uses local-time-based timestamps.
Workers and the database should use a consistent time zone
until UTC scheduling is implemented.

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
            "started_at": "2026-12-20T10:00:00",
            "finished_at": "2026-12-20T10:00:01",
            "status": "SUCCESS"
        }
    ]
}
```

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

Automated unit and integration testing is planned.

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

- [ ] Standardized UTC timestamps
- [ ] Abandoned job detection
- [ ] Automatic job recovery
- [ ] Job ownership and recovery safeguards
- [ ] Task execution timeouts
- [ ] Interrupted job retry handling

### Phase 4 — Job Priorities and Concurrency

- [ ] Priority-based job scheduling
- [ ] Concurrent task execution within workers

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
- Graceful shutdown
- Database referential integrity
- Separation of concerns

## Current Limitations

- Jobs abandoned by crashed workers are not automatically
  recovered yet.
- Task execution timeouts are not yet implemented.
- Job scheduling timestamps have not yet been standardized to UTC.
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