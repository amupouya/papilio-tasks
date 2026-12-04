from .._kafka._router import GroupRouter
from ._native import Topic


class KafkaRouter(GroupRouter[Topic]):
    """Collect module subscriptions without binding to a running broker."""
