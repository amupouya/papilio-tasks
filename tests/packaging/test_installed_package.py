from importlib import import_module
from importlib.metadata import distribution
from importlib.resources import files
from importlib.util import find_spec
from os import environ

TASKIQ_BACKENDS = (
    "taskiq-aio-kafka",
    "taskiq-aio-pika",
    "taskiq-aio-sqs",
    "taskiq-nats",
    "taskiq-postgres",
    "taskiq-postgresql",
    "taskiq-redis",
    "taskiq-service-bus",
    "taskiq-sqs",
    "taskiq-ydb",
    "pyzmq",
)
FASTSTREAM_BACKENDS = ("confluent", "kafka", "mqtt", "nats", "rabbit", "redis")
FRAMEWORKS = {
    "base": set[str](),
    "taskiq": {"taskiq"},
    "faststream": {"faststream"},
    "all": {"faststream", "taskiq"},
}


def test_wheel_installs_the_selected_integrations() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    package = distribution("papilio-tasks")

    for name in ("papilio_tasks.taskiq", "papilio_tasks.faststream"):
        import_module(name)

    package_files = files("papilio_tasks")
    typing_marker = package_files.joinpath("py.typed")
    assert typing_marker.is_file()
    assert package.metadata["License-Expression"] == "MIT"

    for framework in ("taskiq", "faststream"):
        spec = find_spec(framework)
        assert (spec is not None) == (framework in FRAMEWORKS[profile])

    if profile == "all":
        for backend_distribution in TASKIQ_BACKENDS:
            distribution(backend_distribution)
        for backend in FASTSTREAM_BACKENDS:
            import_module(f"faststream.{backend}")
