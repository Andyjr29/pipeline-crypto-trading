"""Réglages partagés des DAGs."""

import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.logging_utils import get_logger  # noqa: E402

log = get_logger("airflow.alert")


def alert(context: dict) -> None:
    """Alerte d'échec (log ERROR) ; point d'extension pour e-mail ou Slack."""
    ti = context["task_instance"]
    log.error("task_failed", extra={"ctx": {"dag": ti.dag_id, "task": ti.task_id}})


DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": alert,
}
