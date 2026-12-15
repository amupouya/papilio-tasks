from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .logging import TaskLoggingMiddleware
    from .retry import SimpleRetryMiddleware, SmartRetryMiddleware

__all__ = ["SimpleRetryMiddleware", "SmartRetryMiddleware", "TaskLoggingMiddleware"]


def __getattr__(name: str) -> object:
    if name not in __all__:
        raise AttributeError(f"module {__package__!r} has no attribute {name!r}")
    feature = ".logging" if name == "TaskLoggingMiddleware" else ".retry"
    module = import_module(feature, __package__)
    return getattr(module, name)
