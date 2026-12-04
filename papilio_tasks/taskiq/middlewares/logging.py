from logging import INFO, WARNING, Logger, getLogger

try:
    from taskiq import TaskiqMessage, TaskiqMiddleware, TaskiqResult
    from taskiq.exceptions import NoResultError
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "Task logging requires papilio-tasks[taskiq].", name=error.name
    ) from error

__all__ = ["TaskLoggingMiddleware"]


class TaskLoggingMiddleware(TaskiqMiddleware):
    """Write one structured log record when a task attempt finishes."""

    def __init__(self, logger: Logger | None = None) -> None:
        super().__init__()
        self._logger = (
            logger if logger is not None else getLogger("papilio_tasks.taskiq.tasks")
        )

    def post_execute(
        self, message: TaskiqMessage, result: TaskiqResult[object]
    ) -> None:
        error = result.error
        outcome = "succeeded"
        level = INFO
        if isinstance(error, NoResultError):
            outcome = "result_skipped"
        elif result.is_err:
            outcome = "failed"
            level = WARNING

        retry_count: object = message.labels.get("_retries", 0)
        if isinstance(retry_count, str):
            try:
                retry_count = int(retry_count)
            except ValueError:
                retry_count = 0

        self._logger.log(
            level,
            "Task %s %s in %.2f s (id=%s)",
            message.task_name,
            outcome,
            result.execution_time,
            message.task_id,
            extra={
                "task_id": message.task_id,
                "task_name": message.task_name,
                "task_retry_count": retry_count,
                "task_outcome": outcome,
                "task_execution_seconds": result.execution_time,
                "task_error_type": type(error).__name__ if error is not None else None,
            },
        )
