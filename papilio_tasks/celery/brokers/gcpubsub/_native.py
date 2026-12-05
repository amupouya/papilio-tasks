from importlib.util import find_spec

_REQUIRED = ("google.cloud.pubsub_v1", "google.cloud.monitoring_v3")

try:
    from celery import Celery

    for module in _REQUIRED:
        if find_spec(module) is None:
            raise ModuleNotFoundError(f"No module named {module!r}", name=module)
except ModuleNotFoundError as error:
    if error.name not in {"celery", "google", "google.cloud", *_REQUIRED}:
        raise
    raise ModuleNotFoundError(
        "The Celery Pub/Sub integration requires papilio-tasks[celery-gcpubsub].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
