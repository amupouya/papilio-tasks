from importlib.util import find_spec

if find_spec("prometheus_client") is None:
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-prometheus] to export Dramatiq metrics.",
        name="prometheus_client",
    )
else:
    from dramatiq.middleware.prometheus import Prometheus

__all__ = ["Prometheus"]
