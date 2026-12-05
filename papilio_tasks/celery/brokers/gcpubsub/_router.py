from ..._tools.declarations import TaskDeclarations


class PubSubRouter(TaskDeclarations[str]):
    """Declare a feature's tasks and the queue mapped by Kombu to Pub/Sub."""
