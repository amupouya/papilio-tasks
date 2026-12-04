try:
    from faststream_outbox import (
        ExponentialRetry,
        OutboxBroker,
        RetryStrategyProto,
        make_dlq_table,
        make_outbox_table,
    )
except ModuleNotFoundError as error:
    if error.name not in {"faststream", "faststream_outbox"}:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-outbox-postgresql] to use the PostgreSQL outbox.",
        name=error.name,
    ) from error

__all__ = [
    "ExponentialRetry",
    "OutboxBroker",
    "RetryStrategyProto",
    "make_dlq_table",
    "make_outbox_table",
]
