import os
from importlib import import_module
from importlib.metadata import distribution
from importlib.resources import files
from importlib.util import find_spec
from os import environ
from pathlib import Path
from platform import python_implementation
from re import sub
from subprocess import run
from sys import executable
from sysconfig import get_path

import pytest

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
    "taskiq-dishka": {"taskiq", "dishka"},
    "taskiq-zmq": {"taskiq"},
    "taskiq-rabbit": {"taskiq"},
    "taskiq-rabbit-dishka": {"taskiq", "dishka"},
    "taskiq-redis": {"taskiq"},
    "taskiq-nats": {"taskiq"},
    "taskiq-kafka": {"taskiq"},
    "taskiq-sqs": {"taskiq"},
    "taskiq-aio-sqs": {"taskiq"},
    "taskiq-postgresql": {"taskiq"},
    "taskiq-postgres-schedule": {"taskiq"},
    "taskiq-ydb": {"taskiq"},
    "taskiq-service-bus": {"taskiq"},
    "faststream": {"faststream"},
    "faststream-cli": {"faststream"},
    "faststream-dishka": {"dishka", "faststream"},
    "faststream-rabbit": {"faststream"},
    "faststream-kafka": {"faststream"},
    "faststream-confluent": {"faststream"},
    "faststream-nats": {"faststream"},
    "faststream-redis": {"faststream"},
    "faststream-results-redis": {"faststream"},
    "faststream-mqtt": {"faststream"},
    "faststream-outbox-postgresql": {"faststream"},
    "faststream-inbox-postgresql": set[str](),
    "celery-rabbit": {"celery"},
    "celery-memory": {"celery"},
    "celery-redis-list": {"celery"},
    "celery-sqs": {"celery"},
    "celery-pgmq": {"celery"},
    "celery-confluent": {"celery"},
    "celery-gcpubsub": {"celery"},
    "celery-zookeeper": {"celery"},
    "celery-azure-storage-queues": {"celery"},
    "celery-redbeat": {"celery"},
    "celery-solar": {"celery"},
    "celery-results-sqlalchemy": {"celery"},
    "celery-results-s3": {"celery"},
    "celery-pydantic": {"celery"},
    "celery-cli": {"celery"},
    "celery-gevent": {"celery"},
    "all": {"celery", "faststream", "taskiq"},
}

TASKIQ_NAMESPACES = (
    "papilio_tasks.taskiq",
    "papilio_tasks.taskiq._tools",
    "papilio_tasks.taskiq._tools.wire",
    "papilio_tasks.taskiq.brokers",
    "papilio_tasks.taskiq.cli",
    "papilio_tasks.taskiq.dependencies",
    "papilio_tasks.taskiq.middlewares",
    "papilio_tasks.taskiq.options",
    "papilio_tasks.taskiq.results",
    "papilio_tasks.taskiq.results.s3",
    "papilio_tasks.taskiq.schedulers",
    "papilio_tasks.taskiq.schedulers.sources",
    "papilio_tasks.taskiq.schedulers.triggers",
)


def test_taskiq_namespaces_do_not_load_optional_packages() -> None:
    script = """
from importlib import import_module
from sys import argv, modules, stdlib_module_names

before = set(modules)
for namespace in argv[1:]:
    import_module(namespace)

from papilio_tasks.taskiq import Cron, Interval, Retry, TaskOptions
from papilio_tasks.taskiq.schedulers import At, Cron as ScheduleCron

assert Cron("* * * * *").expression == "* * * * *"
assert ScheduleCron is Cron
assert At.__name__ == 'At'
assert Interval(10).seconds == 10
assert Retry(2).on == (Exception,)
assert set(TaskOptions.__optional_keys__) == {'name', 'schedule', 'retry', 'labels'}

loaded = set(modules) - before
roots = {name.partition('.')[0] for name in loaded}
unexpected = roots - stdlib_module_names - {'papilio_tasks'}
assert not unexpected, sorted(unexpected)
"""
    run([executable, "-I", "-c", script, *TASKIQ_NAMESPACES], check=True)


def test_common_scheduler_import_is_opt_in() -> None:
    namespace = import_module("papilio_tasks.taskiq.schedulers")
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if "taskiq" in FRAMEWORKS[profile]:
        assert namespace.Scheduler.__name__ == "Scheduler"
    else:
        with pytest.raises(ModuleNotFoundError, match=r"papilio-tasks\[taskiq\]"):
            _ = namespace.Scheduler


def test_installed_cli_help_version_and_optional_runtime() -> None:
    filename = "papilio-tasks.exe" if os.name == "nt" else "papilio-tasks"
    cli = Path(get_path("scripts"), filename)
    help_result = run([cli, "--help"], check=True, capture_output=True, text=True)
    assert "broker" in help_result.stdout and "scheduler" in help_result.stdout
    version_result = run([cli, "--version"], check=True, capture_output=True, text=True)
    assert version_result.stdout.strip() == distribution("papilio-tasks").version

    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if "taskiq" not in FRAMEWORKS[profile]:
        missing = run(
            [cli, "broker", "run", "app:broker"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert missing.returncode == 2
        assert "papilio-tasks[taskiq]" in missing.stderr
        return

    for group, command, flag in (
        ("broker", "run", "--max-prefetch"),
        ("scheduler", "beat", "--update-interval"),
    ):
        native_help = run(
            [cli, group, command, "--help"], check=True, capture_output=True, text=True
        )
        assert f"papilio-tasks {group} {command}" in native_help.stdout
        assert flag in native_help.stdout

    invalid = run(
        [cli, "scheduler", "beat", "app:scheduler", "--loop-interval", "0"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert invalid.returncode == 2
    assert "--loop-interval" in invalid.stderr


def test_faststream_cli_forwards_native_run_options() -> None:
    filename = "papilio-faststream.exe" if os.name == "nt" else "papilio-faststream"
    cli = Path(get_path("scripts"), filename)
    help_result = run([cli, "--help"], check=True, capture_output=True, text=True)
    assert "worker" in help_result.stdout and "outbox" in help_result.stdout
    version_result = run([cli, "--version"], check=True, capture_output=True, text=True)
    assert version_result.stdout.strip() == distribution("papilio-tasks").version

    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    for group in ("worker", "outbox"):
        command = [cli, group, "run", "--help"]
        result = run(command, capture_output=True, text=True, check=False)
        if profile in {"faststream-cli", "all"}:
            assert result.returncode == 0
            rendered = sub(r"\x1b\[[0-9;]*m", "", result.stdout)
            assert f"papilio-faststream {group} run" in rendered
            assert "--workers" in rendered and "--log-level" in rendered
        else:
            assert result.returncode == 2
            assert "papilio-tasks[faststream-cli]" in result.stderr


def test_celery_cli_preserves_native_options_and_exit_status() -> None:
    filename = "papilio-celery.exe" if os.name == "nt" else "papilio-celery"
    cli = Path(get_path("scripts"), filename)
    help_result = run([cli, "--help"], check=True, capture_output=True, text=True)
    assert {"worker", "scheduler", "native"} <= set(help_result.stdout.split())
    version_result = run([cli, "--version"], check=True, capture_output=True, text=True)
    assert version_result.stdout.strip() == distribution("papilio-tasks").version

    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if "celery" not in FRAMEWORKS[profile]:
        missing = run(
            [cli, "worker", "run", "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert missing.returncode == 2
        assert "papilio-tasks[celery-cli]" in missing.stderr
        return

    for args, option in (
        (["worker", "run"], "--concurrency"),
        (["scheduler", "beat"], "--max-interval"),
        (["native", "inspect"], "--destination"),
    ):
        result = run([cli, *args, "--help"], check=True, capture_output=True, text=True)
        assert option in result.stdout
        assert "Papilio Tasks" not in result.stderr

    invalid = run(
        [cli, "worker", "run", "missing_cli_app:app"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert invalid.returncode == 2
    assert "missing_cli_app" in invalid.stderr
    assert "Papilio Tasks" not in invalid.stderr

    if profile == "celery-cli":
        missing_pool = run(
            [cli, "worker", "run", "multi", "--pool=gevent"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert missing_pool.returncode == 2
        assert "papilio-tasks[celery-gevent]" in missing_pool.stderr
        assert "Traceback" not in missing_pool.stderr


def test_faststream_result_storage_is_opt_in() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    namespace = "papilio_tasks.faststream.results.redis"
    if profile == "faststream-results-redis":
        assert (
            import_module(namespace).RedisResultBackend.__name__ == "RedisResultBackend"
        )
        assert find_spec("taskiq") is None
        assert find_spec("nats") is None
    elif profile == "faststream":
        import_module("papilio_tasks.faststream.results")
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-results-redis\]"
        ):
            import_module(namespace)


def test_faststream_inbox_storage_is_opt_in() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    import_module("papilio_tasks.faststream.inbox")
    namespace = "papilio_tasks.faststream.inbox.postgresql"
    if profile == "faststream-inbox-postgresql":
        assert import_module(namespace).Inbox.__name__ == "Inbox"
        assert find_spec("faststream") is None
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-inbox-postgresql\]"
        ):
            import_module(namespace)


@pytest.mark.parametrize(
    ("name", "exports"),
    (
        (
            "retry",
            {
                "RetryMiddleware",
                "RetryPolicy",
                "SimpleRetryMiddleware",
                "SmartRetryMiddleware",
                "retry_with",
            },
        ),
        (
            "retry.middleware",
            {"RetryMiddleware", "SimpleRetryMiddleware", "SmartRetryMiddleware"},
        ),
        ("logging", {"TaskLoggingMiddleware"}),
    ),
)
def test_taskiq_middleware_import_is_opt_in(name: str, exports: set[str]) -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    namespace = f"papilio_tasks.taskiq.middlewares.{name}"
    if "taskiq" in FRAMEWORKS[profile]:
        middleware = import_module(namespace)
        assert set(middleware.__all__) == exports
        assert all(hasattr(middleware, name) for name in exports)
    else:
        with pytest.raises(ModuleNotFoundError, match=r"papilio-tasks\[taskiq\]"):
            import_module(namespace)


def test_common_taskiq_middleware_imports_are_available_when_selected() -> None:
    namespace = import_module("papilio_tasks.taskiq.middlewares")
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    for symbol in (
        "SimpleRetryMiddleware",
        "SmartRetryMiddleware",
        "TaskLoggingMiddleware",
    ):
        if "taskiq" in FRAMEWORKS[profile]:
            assert getattr(namespace, symbol).__name__ == symbol
        else:
            with pytest.raises(ModuleNotFoundError, match=r"papilio-tasks\[taskiq\]"):
                getattr(namespace, symbol)


@pytest.mark.parametrize(
    ("backend", "extra", "profiles"),
    (
        (
            "memory",
            "taskiq",
            (
                "taskiq",
                "taskiq-dishka",
                "taskiq-rabbit",
                "taskiq-rabbit-dishka",
                "taskiq-redis",
                "taskiq-nats",
                "taskiq-kafka",
                "taskiq-zmq",
                "taskiq-sqs",
                "taskiq-aio-sqs",
                "taskiq-postgresql",
                "taskiq-postgres-schedule",
                "taskiq-ydb",
                "taskiq-service-bus",
                "all",
            ),
        ),
        ("rabbit", "taskiq-rabbit", ("taskiq-rabbit", "taskiq-rabbit-dishka", "all")),
        ("redis_list", "taskiq-redis", ("taskiq-redis", "all")),
        ("redis_stream", "taskiq-redis", ("taskiq-redis", "all")),
        ("redis_pubsub", "taskiq-redis", ("taskiq-redis", "all")),
        ("nats", "taskiq-nats", ("taskiq-nats", "all")),
        ("kafka", "taskiq-kafka", ("taskiq-kafka", "all")),
        ("zmq", "taskiq-zmq", ("taskiq-zmq", "all")),
        ("sqs.capo", "taskiq-sqs", ("taskiq-sqs", "all")),
        ("sqs.aio", "taskiq-aio-sqs", ("taskiq-aio-sqs", "all")),
        ("postgresql", "taskiq-postgresql", ("taskiq-postgresql", "all")),
        ("ydb", "taskiq-ydb", ("taskiq-ydb", "all")),
        ("service_bus", "taskiq-service-bus", ("taskiq-service-bus", "all")),
    ),
)
def test_broker_import_requires_its_own_extra(
    backend: str,
    extra: str,
    profiles: tuple[str, ...],
) -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    namespace = f"papilio_tasks.taskiq.brokers.{backend}"
    if profile in profiles:
        import_module(namespace)
    else:
        with pytest.raises(ModuleNotFoundError) as error:
            import_module(namespace)
        assert f"papilio-tasks[{extra}]" in str(error.value)


@pytest.mark.parametrize(
    ("backend", "extra", "name"),
    (
        ("postgresql", "taskiq-postgres-schedule", "AsyncpgScheduleSource"),
        ("ydb", "taskiq-ydb", "YdbScheduleSource"),
    ),
)
def test_schedule_source_import_requires_its_own_extra(
    backend: str, extra: str, name: str
) -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    namespace = f"papilio_tasks.taskiq.schedulers.sources.{backend}"
    if profile in {extra, "all"}:
        integration = import_module(namespace)
        assert hasattr(integration, name)
    else:
        with pytest.raises(ModuleNotFoundError) as error:
            import_module(namespace)
        assert f"papilio-tasks[{extra}]" in str(error.value)


def test_sqs_driver_isolation_preserves_taskiq_imports() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile not in {"taskiq-sqs", "taskiq-aio-sqs"}:
        pytest.skip("This installation does not select a single SQS driver.")

    driver = "capo" if profile == "taskiq-sqs" else "aio"
    script = """
from importlib import import_module
from sys import argv, modules

from taskiq import compat

before = vars(compat).copy()
result_backend = f"papilio_tasks.taskiq.results.s3.{argv[1]}"
broker = f"papilio_tasks.taskiq.brokers.sqs.{argv[1]}"
assert hasattr(import_module(result_backend), "S3ResultBackend")
assert vars(compat) == before
assert broker not in modules
import_module(broker)
assert vars(compat) == before
other_driver = "taskiq_aio_sqs" if argv[1] == "capo" else "taskiq_sqs"
assert other_driver not in modules
"""
    run([executable, "-I", "-c", script, driver], check=True)


@pytest.mark.parametrize(
    ("backend", "extra", "name"),
    (
        ("postgresql", "taskiq-postgresql", "PostgresqlResultBackend"),
        ("ydb", "taskiq-ydb", "YdbResultBackend"),
    ),
)
def test_result_backend_import_requires_its_own_extra(
    backend: str, extra: str, name: str
) -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    namespace = f"papilio_tasks.taskiq.results.{backend}"
    if profile in {extra, "all"}:
        integration = import_module(namespace)
        assert hasattr(integration, name)
    else:
        with pytest.raises(ModuleNotFoundError) as error:
            import_module(namespace)
        assert f"papilio-tasks[{extra}]" in str(error.value)


def test_dishka_worker_import_is_opt_in() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    namespace = "papilio_tasks.taskiq.dependencies.dishka"
    if profile in {"taskiq-dishka", "taskiq-rabbit-dishka"}:
        integration = import_module(namespace)
        assert hasattr(integration, "setup_dishka")
        assert hasattr(integration, "service_task")
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[taskiq-dishka\]"
        ):
            import_module(namespace)


def test_rabbit_producer_provider_is_opt_in() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile not in {"taskiq-rabbit", "taskiq-rabbit-dishka", "all"}:
        pytest.skip("This installation does not include RabbitMQ.")

    script = """
from sys import modules

import papilio_tasks.taskiq.brokers.rabbit

assert 'dishka' not in modules
"""
    run([executable, "-I", "-c", script], check=True)

    namespace = "papilio_tasks.taskiq.brokers.rabbit.dishka"
    if profile == "taskiq-rabbit-dishka":
        integration = import_module(namespace)
        assert hasattr(integration, "RabbitProducerProvider")
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[taskiq-rabbit-dishka\]"
        ):
            import_module(namespace)


def test_wheel_installs_the_selected_integrations() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    package = distribution("papilio-tasks")

    for name in (
        "papilio_tasks.taskiq",
        "papilio_tasks.faststream",
        "papilio_tasks.celery",
    ):
        import_module(name)

    package_files = files("papilio_tasks")
    typing_marker = package_files.joinpath("py.typed")
    assert typing_marker.is_file()
    assert package.metadata["License-Expression"] == "MIT"

    for framework in ("taskiq", "faststream", "celery", "dishka"):
        spec = find_spec(framework)
        assert (spec is not None) == (framework in FRAMEWORKS[profile])

    if profile in {"celery-sqs", "celery-results-s3", "all"}:
        distribution("boto3")
    if profile in {"celery-gevent", "all"}:
        distribution("gevent")

    if profile == "all":
        for backend_distribution in TASKIQ_BACKENDS:
            distribution(backend_distribution)
        for backend in FASTSTREAM_BACKENDS:
            import_module(f"faststream.{backend}")


def test_celery_rabbit_import_is_opt_in() -> None:
    import_module("papilio_tasks.celery.brokers")
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    path = "papilio_tasks.celery.brokers.rabbit"
    if "celery" in FRAMEWORKS[profile]:
        rabbit = import_module(path)
        assert set(rabbit.__all__) == {"Exchange", "Queue", "RabbitApp", "RabbitRouter"}
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[celery-rabbit\]"
        ):
            import_module(path)


def test_celery_memory_canvas_and_schedules_imports_are_opt_in() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    paths = (
        (
            "papilio_tasks.celery.brokers.memory",
            "celery-memory",
            {"InMemoryApp", "InMemoryRouter"},
        ),
        (
            "papilio_tasks.celery.canvas",
            "celery",
            {"Signature", "chain", "chord", "group"},
        ),
        (
            "papilio_tasks.celery.schedules",
            "celery",
            {"Periodic", "Schedule", "crontab", "schedule", "solar"},
        ),
    )
    for path, extra, exports in paths:
        if "celery" in FRAMEWORKS[profile]:
            capability = import_module(path)
            assert exports <= set(capability.__all__)
        else:
            with pytest.raises(ModuleNotFoundError, match=rf"papilio-tasks\[{extra}\]"):
                import_module(path)


def test_celery_redis_list_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.brokers.redis_list"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile in {"celery-redis-list", "celery-redbeat", "all"}:
        redis = import_module(path)
        assert set(redis.__all__) == {"RedisListApp", "RedisListRouter"}
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[celery-redis-list\]"
        ):
            import_module(path)


def test_celery_sqs_import_requires_celery_and_boto3() -> None:
    path = "papilio_tasks.celery.brokers.sqs"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if "celery" in FRAMEWORKS[profile] and find_spec("boto3") is not None:
        sqs = import_module(path)
        assert set(sqs.__all__) == {"SQSApp", "SQSRouter"}
    else:
        with pytest.raises(ModuleNotFoundError, match=r"papilio-tasks\[celery-sqs\]"):
            import_module(path)


def test_celery_pgmq_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.brokers.pgmq"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile in {"celery-pgmq", "all"}:
        pgmq = import_module(path)
        assert set(pgmq.__all__) == {"Exchange", "PGMQApp", "PGMQRouter", "Queue"}
    else:
        with pytest.raises(ModuleNotFoundError, match=r"papilio-tasks\[celery-pgmq\]"):
            import_module(path)


def test_celery_redbeat_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.schedules.redbeat"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile in {"celery-redbeat", "all"}:
        redbeat = import_module(path)
        assert set(redbeat.__all__) == {"RedBeatEntry", "RedBeatStore"}
    else:
        extra = "celery-redbeat" if "celery" in FRAMEWORKS[profile] else "celery"
        with pytest.raises(ModuleNotFoundError, match=rf"papilio-tasks\[{extra}\]"):
            import_module(path)


def test_celery_solar_extra_registers_a_native_solar_schedule() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile not in {"celery-solar", "all"} or python_implementation() == "PyPy":
        pytest.skip(
            "Celery installs its solar dependency for the selected CPython profiles."
        )

    verification = """\
from datetime import datetime, timedelta, timezone

from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter
from papilio_tasks.celery.schedules import solar

midnight = datetime(2026, 1, 1, tzinfo=timezone.utc)
sunrise = solar("sunrise", 35.6892, 51.3890, nowfun=lambda: midnight)
router = InMemoryRouter()

@router.task(name="lighting.open", schedule=sunrise)
def open_blinds():
    pass

with InMemoryApp() as app:
    app.include_router(router)
    entry = app.conf.beat_schedule["lighting.open"]
    assert entry["schedule"] is sunrise
    assert timedelta(hours=3) < sunrise.remaining_estimate(midnight) < timedelta(hours=5)
"""
    verified = run(
        [executable, "-I", "-c", verification],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert verified.returncode == 0, verified.stderr


def test_celery_confluent_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.brokers.confluent"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile in {"celery-confluent", "all"}:
        confluent = import_module(path)
        assert set(confluent.__all__) == {"ConfluentApp", "ConfluentRouter"}
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[celery-confluent\]"
        ):
            import_module(path)


def test_celery_pubsub_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.brokers.gcpubsub"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile == "celery-gcpubsub":
        pubsub = import_module(path)
        assert set(pubsub.__all__) == {"PubSubApp", "PubSubRouter"}
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[celery-gcpubsub\]"
        ):
            import_module(path)


def test_celery_zookeeper_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.brokers.zookeeper"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile in {"celery-zookeeper", "all"}:
        zookeeper = import_module(path)
        assert set(zookeeper.__all__) == {"ZooKeeperApp", "ZooKeeperRouter"}
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[celery-zookeeper\]"
        ):
            import_module(path)


def test_celery_azure_storage_queues_import_is_opt_in() -> None:
    path = "papilio_tasks.celery.brokers.azure_storage_queues"
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    if profile in {"celery-azure-storage-queues", "all"}:
        azure_queues = import_module(path)
        assert set(azure_queues.__all__) == {
            "AzureStorageQueuesApp",
            "AzureStorageQueuesRouter",
        }
    else:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[celery-azure-storage-queues\]"
        ):
            import_module(path)


def test_faststream_transport_and_outbox_storage_are_independent() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    import_module("papilio_tasks.faststream.outbox")
    rabbit = "papilio_tasks.faststream.brokers.rabbit"
    kafka = "papilio_tasks.faststream.brokers.kafka"
    confluent = "papilio_tasks.faststream.brokers.confluent"
    nats = "papilio_tasks.faststream.brokers.nats"
    redis_list = "papilio_tasks.faststream.brokers.redis_list"
    redis_stream = "papilio_tasks.faststream.brokers.redis_stream"
    redis_pubsub = "papilio_tasks.faststream.brokers.redis_pubsub"
    mqtt = "papilio_tasks.faststream.brokers.mqtt"
    postgres = "papilio_tasks.faststream.outbox.postgresql"
    assert find_spec("papilio_tasks.faststream.brokers.redis") is None
    assert find_spec("papilio_tasks.faststream.brokers._kafka") is None
    assert find_spec("papilio_tasks.taskiq.brokers.redis") is None
    if profile in {"faststream-rabbit", "all"}:
        assert import_module(rabbit).RabbitApp.__name__ == "RabbitApp"
        assert find_spec("faststream_outbox") is None
    if profile in {"faststream-kafka", "all"}:
        assert import_module(kafka).KafkaApp.__name__ == "KafkaApp"
        assert find_spec("faststream_outbox") is None
    if profile in {"faststream-confluent", "all"}:
        assert import_module(confluent).KafkaApp.__name__ == "KafkaApp"
        assert find_spec("faststream_outbox") is None
    if profile in {"faststream-nats", "all"}:
        assert import_module(nats).NatsApp.__name__ == "NatsApp"
        assert find_spec("faststream_outbox") is None
    if profile in {"faststream-redis", "all"}:
        assert import_module(redis_stream).RedisStreamApp.__name__ == "RedisStreamApp"
        assert import_module(redis_list).RedisListApp.__name__ == "RedisListApp"
        assert import_module(redis_pubsub).RedisPubSubApp.__name__ == "RedisPubSubApp"
        assert find_spec("faststream_outbox") is None
    if profile in {"faststream-mqtt", "all"}:
        assert import_module(mqtt).MQTTApp.__name__ == "MQTTApp"
        assert find_spec("faststream_outbox") is None
    if profile == "faststream-mqtt":
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    if profile == "faststream-redis":
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    if profile == "faststream-nats":
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    if profile == "faststream-confluent":
        assert find_spec("aiokafka") is None
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    if profile == "faststream-kafka":
        assert find_spec("confluent_kafka") is None
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    if profile == "faststream-outbox-postgresql":
        assert import_module(postgres).PostgresOutbox.__name__ == "PostgresOutbox"
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    elif profile in {"base", "faststream"}:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-rabbit\]"
        ):
            import_module(rabbit)
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-kafka\]"
        ):
            import_module(kafka)
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-confluent\]"
        ):
            import_module(confluent)
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-nats\]"
        ):
            import_module(nats)
        for namespace in (redis_list, redis_stream, redis_pubsub):
            with pytest.raises(
                ModuleNotFoundError, match=r"papilio-tasks\[faststream-redis\]"
            ):
                import_module(namespace)
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-mqtt\]"
        ):
            import_module(mqtt)
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-outbox-postgresql\]"
        ):
            import_module(postgres)


def test_faststream_subscriber_injection_is_optional() -> None:
    profile = environ.get("PAPILIO_TEST_PROFILE", "base")
    import_module("papilio_tasks.faststream.dependencies")
    path = "papilio_tasks.faststream.dependencies.dishka"
    if profile == "faststream-dishka":
        assert import_module(path).setup_dishka.__name__ == "setup_dishka"
        assert find_spec("aio_pika") is None
        assert find_spec("taskiq") is None
    elif profile in {"base", "faststream"}:
        with pytest.raises(
            ModuleNotFoundError, match=r"papilio-tasks\[faststream-dishka\]"
        ):
            import_module(path)
