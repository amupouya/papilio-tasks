from ..._tools.declarations import TaskDeclarations
from ._native import Queue


class RabbitRouter(TaskDeclarations[str | Queue]):
    """Declare a feature's RabbitMQ tasks and default destination."""
