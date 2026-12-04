from ..options import Retry

RETRY_LABELS = frozenset({"retry_on_error", "max_retries", "types_of_exceptions"})


def retry_labels(policy: object) -> dict[str, object]:
    if policy is False:
        return {"retry_on_error": False}
    if isinstance(policy, Retry):
        return {
            "retry_on_error": True,
            "max_retries": policy.max_retries + 1,
            "types_of_exceptions": policy.on,
        }
    raise TypeError("retry requires a Retry policy or False.")
