from ..._tools.declarations import TaskDeclarations


class RedisListRouter(TaskDeclarations[str]):
    """Declare a feature's tasks and default Redis List queue."""
