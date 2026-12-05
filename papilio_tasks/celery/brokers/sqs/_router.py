from ..._tools.declarations import TaskDeclarations


class SQSRouter(TaskDeclarations[str]):
    """Declare a feature's tasks and a default Standard or FIFO queue."""
