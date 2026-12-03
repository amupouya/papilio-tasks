from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from importlib.metadata import PackageNotFoundError, version
from typing import TypeVar

from pydantic import BaseModel
from taskiq import compat

_Model = TypeVar("_Model", bound=BaseModel)


def _model_validate(model: type[_Model], data: object) -> _Model:
    return model.model_validate(data)


@contextmanager
def support_legacy_import() -> Generator[None, None, None]:
    """Supply the removed Pydantic aliases only while importing taskiq-sqs 0.1.0."""
    try:
        needs_aliases = version("taskiq-sqs") == "0.1.0"
    except PackageNotFoundError:
        needs_aliases = False
    with ExitStack() as stack:
        if needs_aliases:
            aliases = {
                "model_dump": BaseModel.model_dump,
                "model_validate": _model_validate,
            }
            for name, function in aliases.items():
                if not hasattr(compat, name):
                    setattr(compat, name, function)
                    stack.callback(delattr, compat, name)
        yield
