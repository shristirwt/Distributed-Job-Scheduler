import sys
import logging
from worker.tasks import JOB_FUNCTIONS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s"
)

logger = logging.getLogger("task_runner")


def main():

    if len(sys.argv) != 2:
        logger.error("Task name is required.")
        return 1

    task_name = sys.argv[1]

    task_info = JOB_FUNCTIONS.get(task_name)

    if task_info is None:
        logger.error(f"Unknown task: {task_name}")
        return 1

    try:
        task_info["function"]()
        return 0

    except Exception:
        logger.exception("Task execution failed.")
        return 1


if __name__ == "__main__":
    sys.exit(main())