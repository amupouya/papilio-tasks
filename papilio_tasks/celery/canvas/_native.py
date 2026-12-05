try:
    from celery.canvas import (
        Signature,
        chain,
        chord,
        chunks,
        group,
        signature,
        xmap,
        xstarmap,
    )
except ModuleNotFoundError as error:
    if error.name != "celery":
        raise
    raise ModuleNotFoundError(
        "Celery Canvas requires papilio-tasks[celery].", name=error.name
    ) from error

__all__ = [
    "Signature",
    "chain",
    "chord",
    "chunks",
    "group",
    "signature",
    "xmap",
    "xstarmap",
]
