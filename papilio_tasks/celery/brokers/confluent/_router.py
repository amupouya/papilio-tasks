from ..._tools.declarations import TaskDeclarations


class ConfluentRouter(TaskDeclarations[str]):
    """Declare a feature's tasks and the Kafka topic used as its Celery queue."""
