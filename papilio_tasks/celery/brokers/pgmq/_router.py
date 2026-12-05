from ..._tools.declarations import TaskDeclarations
from ._native import Queue


class PGMQRouter(TaskDeclarations[str | Queue]):
    """Declare a feature's tasks and a default PostgreSQL PGMQ queue."""
