from dataclasses import dataclass, field
from functools import singledispatch

from faststream.context import ContextRepo
from faststream.message import gen_cor_id

RESULT_HEADER = "papilio-result-id"


@dataclass(frozen=True, slots=True)
class ResultMessage:
    """Identifier for a publication requesting a subscriber result."""

    id: str = field(default_factory=gen_cor_id)


@singledispatch
def retry_pending(
    raw: object, context: ContextRepo, error: Exception, nack: bool
) -> bool:
    """A negative acknowledgement stays pending unless the transport reports exhaustion."""
    return nack
