from functools import update_wrapper
from types import FunctionType


def copy_task_function(handler: FunctionType) -> FunctionType:
    """Keep Taskiq's native registration changes on a separate function."""
    function = FunctionType(
        handler.__code__,
        handler.__globals__,
        handler.__name__,
        handler.__defaults__,
        handler.__closure__,
    )
    update_wrapper(function, handler)
    function.__kwdefaults__ = handler.__kwdefaults__
    return function
