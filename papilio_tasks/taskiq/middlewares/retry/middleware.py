from logging import getLogger

try:
    from taskiq import TaskiqMessage, TaskiqMiddleware, TaskiqResult
    from taskiq.exceptions import NoResultError
    from taskiq.labels import prepare_label
    from taskiq.utils import maybe_awaitable
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "Retry middleware requires papilio-tasks[taskiq].", name=error.name
    ) from error

from ._policy import policy_for

__all__ = ["RetryMiddleware"]

_logger = getLogger(__name__)
_ATTEMPT = "_retries"


def _outgoing_message(message: TaskiqMessage, attempt: int) -> TaskiqMessage:
    labels = dict(message.labels)
    labels.pop("delay", None)
    labels.pop("types_of_exceptions", None)
    labels[_ATTEMPT] = attempt
    prepared = {name: prepare_label(value) for name, value in labels.items()}
    return TaskiqMessage(
        task_id=message.task_id,
        task_name=message.task_name,
        args=message.args,
        kwargs=message.kwargs,
        labels={name: value for name, (value, _) in prepared.items()},
        labels_types={name: kind for name, (_, kind) in prepared.items()},
    )


class RetryMiddleware(TaskiqMiddleware):
    """Republish opted-in tasks and retain their original error if a send fails."""

    async def on_error(
        self,
        message: TaskiqMessage,
        result: TaskiqResult[object],
        exception: BaseException,
    ) -> None:
        if not isinstance(exception, Exception) or isinstance(exception, NoResultError):
            return
        task = self.broker.find_task(message.task_name)
        if task is None:
            return
        policy = policy_for(task.original_func)
        if policy is None or not isinstance(exception, policy.exceptions):
            return

        previous: object = message.labels.get(_ATTEMPT, 0)
        if type(previous) is not int or previous < 0 or previous >= policy.max_retries:
            return

        await self._republish(message, result, previous + 1)

    async def _republish(
        self, message: TaskiqMessage, result: TaskiqResult[object], attempt: int
    ) -> None:
        middlewares = self.broker.middlewares
        try:
            outgoing = _outgoing_message(message, attempt)
            for middleware in middlewares:
                if type(middleware).pre_send is not TaskiqMiddleware.pre_send:
                    outgoing = await maybe_awaitable(middleware.pre_send(outgoing))
            delivery = self.broker.formatter.dumps(outgoing)
        except Exception:
            _logger.exception(
                "Could not prepare retry %d for %s", attempt, message.task_id
            )
            return

        try:
            await self.broker.kick(delivery)
        except Exception:
            _logger.exception(
                "Could not confirm retry %d for %s", attempt, message.task_id
            )
            return

        result.error = NoResultError()
        try:
            for middleware in reversed(middlewares):
                if type(middleware).post_send is not TaskiqMiddleware.post_send:
                    await maybe_awaitable(middleware.post_send(outgoing))
        except Exception:
            _logger.exception(
                "A send hook failed after retry %d for %s", attempt, message.task_id
            )
