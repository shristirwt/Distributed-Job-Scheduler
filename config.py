import os
from dotenv import load_dotenv

load_dotenv()


SCHEDULER_INTERVAL = int(
    os.getenv("SCHEDULER_INTERVAL", 5)
)

RETRY_BASE_DELAY = int(
    os.getenv("RETRY_BASE_DELAY", 5)
)

TASK_TIMEOUT = int(
    os.getenv("TASK_TIMEOUT", 30)
)

if TASK_TIMEOUT <= 0:
    raise ValueError(
        "TASK_TIMEOUT must be greater than zero"
    )

HEARTBEAT_INTERVAL = int(
    os.getenv("HEARTBEAT_INTERVAL", 5)
)

WORKER_TIMEOUT = int(
    os.getenv("WORKER_TIMEOUT", 20)
)