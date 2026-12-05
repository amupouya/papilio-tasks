from importlib.util import find_spec

try:
    from celery import Celery

    if find_spec("azure.storage.queue") is None:
        raise ModuleNotFoundError(
            "No module named 'azure.storage.queue'", name="azure.storage.queue"
        )
except ModuleNotFoundError as error:
    if error.name not in {"celery", "azure", "azure.storage", "azure.storage.queue"}:
        raise
    raise ModuleNotFoundError(
        "Azure Storage Queues requires papilio-tasks[celery-azure-storage-queues].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
