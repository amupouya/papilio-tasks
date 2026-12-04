from os import environ

import pytest


@pytest.fixture
def rabbit_url() -> str:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to run FastStream delivery tests.")
    return url


@pytest.fixture
def postgres_dsn() -> str:
    dsn = environ.get("PAPILIO_TEST_POSTGRESQL_DSN")
    if dsn is None:
        pytest.skip("Set PAPILIO_TEST_POSTGRESQL_DSN to run outbox tests.")
    return dsn


@pytest.fixture
def kafka_servers() -> str:
    servers = environ.get("PAPILIO_TEST_KAFKA_SERVERS")
    if servers is None:
        pytest.skip("Set PAPILIO_TEST_KAFKA_SERVERS to run FastStream delivery tests.")
    return servers


@pytest.fixture
def nats_url() -> str:
    url = environ.get("PAPILIO_TEST_NATS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_NATS_URL to run FastStream delivery tests.")
    return url


@pytest.fixture
def redis_url() -> str:
    url = environ.get("PAPILIO_TEST_REDIS_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run FastStream delivery tests.")
    return url


@pytest.fixture
def mqtt_url() -> str:
    url = environ.get("PAPILIO_TEST_MQTT_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_MQTT_URL to run FastStream delivery tests.")
    return url
