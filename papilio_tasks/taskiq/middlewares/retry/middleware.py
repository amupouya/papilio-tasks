from collections.abc import Iterable
from uuid import NAMESPACE_URL, uuid5

try:
    from taskiq import TaskiqMessage, TaskiqResult
    from taskiq.kicker import AsyncKicker
    from taskiq.middlewares import SmartRetryMiddleware as _NativeSmartRetry
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "Retry middleware requires papilio-tasks[taskiq].", name=error.name
    ) from error

from ..._tools._publication import TrackedPublication
from ..._tools.retry import log_retry_handoff
from ._policy import policy_for

__all__ = ["RetryMiddleware", "SimpleRetryMiddleware", "SmartRetryMiddleware"]

_BASE_DELAY = "_papilio_retry_base_delay"


class SmartRetryMiddleware(_NativeSmartRetry):
    """Use Taskiq's retry policy and retain the original error on an uncertain handoff."""

    async def on_error(
        self,
        message: TaskiqMessage,
        result: TaskiqResult[object],
        exception: BaseException,
    ) -> None:
        if not isinstance(exception, Exception):
            return
        labels = dict(message.labels)
        previous: object = labels.get("_retries", 0)
        try:
            if isinstance(previous, str):
                previous = int(previous)
        except ValueError:
            return
        if type(previous) is not int or previous < 0:
            return

        task = self.broker.find_task(message.task_name)
        if task is not None:
            for key in ("retry_on_error", "max_retries"):
                if key in task.labels:
                    labels.setdefault(key, task.labels[key])
            legacy = policy_for(task.original_func)
            if legacy is not None and "retry_on_error" not in task.labels:
                if not isinstance(exception, legacy.exceptions):
                    return
                labels.update(retry_on_error=True, max_retries=legacy.max_retries + 1)

        if previous == 0 and "delay" in labels:
            labels[_BASE_DELAY] = labels["delay"]
        labels.pop("delay", None)
        if _BASE_DELAY in labels:
            labels["delay"] = labels[_BASE_DELAY]
        # Taskiq's kicker mutates the labels it receives. Keep the failed attempt intact.
        retry_message = message.model_copy(update={"labels": labels})
        try:
            await super().on_error(retry_message, result, exception)
        except Exception as error:  # noqa: BLE001 - Taskiq must save the original error.
            phase = "store" if self.schedule_source is not None else "publish"
            log_retry_handoff(
                task_id=message.task_id,
                task_name=message.task_name,
                attempt=previous + 1,
                phase=phase,
                confirmed=False,
                error=error,
            )

    async def on_send(
        self, kicker: AsyncKicker[..., object], message: TaskiqMessage, delay: float
    ) -> None:
        # The transport delay belongs to this publication, not to the stored job.
        kicker.labels.pop("delay", None)
        attempt: object = kicker.labels.get("_retries")
        if self.schedule_source is not None:
            if type(attempt) is int and kicker.custom_schedule_id is None:
                name = f"papilio-taskiq/retry/{message.task_id}/{attempt}"
                schedule_id = uuid5(NAMESPACE_URL, name)
                kicker.with_schedule_id(schedule_id.hex)
            await super().on_send(kicker, message, delay)
            log_retry_handoff(
                task_id=message.task_id,
                task_name=message.task_name,
                attempt=attempt,
                phase="store",
                confirmed=True,
            )
            return

        publication = TrackedPublication(kicker.broker)
        kicker.with_broker(publication)
        hook_error: Exception | None = None
        try:
            if delay == 0:
                await kicker.kiq(*message.args, **message.kwargs)
            else:
                await super().on_send(kicker, message, delay)
        except Exception as error:
            if not publication.confirmed:
                raise
            hook_error = error
        log_retry_handoff(
            task_id=message.task_id,
            task_name=message.task_name,
            attempt=attempt,
            phase="publish",
            confirmed=publication.confirmed,
            error=hook_error,
        )


class SimpleRetryMiddleware(SmartRetryMiddleware):
    """Run Taskiq's retry policy without a delivery delay."""

    def __init__(
        self,
        default_retry_count: int = 3,
        default_retry_label: bool = False,
        no_result_on_retry: bool = True,
        types_of_exceptions: Iterable[type[BaseException]] | None = None,
    ) -> None:
        super().__init__(
            default_retry_count=default_retry_count,
            default_retry_label=default_retry_label,
            no_result_on_retry=no_result_on_retry,
            default_delay=0,
            types_of_exceptions=types_of_exceptions,
        )

    def make_delay(self, message: TaskiqMessage, retries: int) -> float:
        return 0


RetryMiddleware = SimpleRetryMiddleware
