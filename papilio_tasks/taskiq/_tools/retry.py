from logging import INFO, WARNING, getLogger
from typing import Literal

from ..options import Retry

RETRY_LABELS = frozenset({"retry_on_error", "max_retries", "types_of_exceptions"})
_logger = getLogger("papilio_tasks.taskiq.retries")


def retry_labels(policy: object) -> dict[str, object]:
    if policy is False:
        return {"retry_on_error": False}
    if isinstance(policy, Retry):
        return {
            "retry_on_error": True,
            "max_retries": policy.max_retries + 1,
            "types_of_exceptions": policy.on,
        }
    raise TypeError("retry requires a Retry policy or False.")


def log_retry_handoff(
    *,
    task_id: str | None,
    task_name: str,
    attempt: object,
    phase: Literal["publish", "store", "dispatch"],
    confirmed: bool,
    error: BaseException | None = None,
) -> None:
    if isinstance(attempt, str):
        try:
            attempt = int(attempt)
        except ValueError:
            return
    if task_id is None or type(attempt) is not int or attempt < 1:
        return

    outcome = "confirmed" if confirmed else "unconfirmed"
    level = INFO if confirmed and error is None else WARNING
    error_type: str | None = None
    if error is not None:
        cause = error.__cause__ or error
        error_type = type(cause).__name__
    try:
        _logger.log(
            level,
            "Retry %s %s for %s",
            phase,
            outcome,
            task_name,
            extra={
                "task_id": task_id,
                "task_name": task_name,
                "task_retry_count": attempt,
                "retry_phase": phase,
                "retry_outcome": outcome,
                "retry_error_type": error_type,
            },
        )
    except Exception:  # noqa: BLE001
        # Application log handlers run synchronously. A handler failure cannot
        # change the retry outcome or the result saved by Taskiq.
        return
