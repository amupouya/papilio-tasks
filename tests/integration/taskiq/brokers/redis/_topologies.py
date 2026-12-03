from collections.abc import Callable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from json import loads
from os import environ
from pathlib import Path
from shutil import which
from socket import socket
from subprocess import STDOUT, Popen, TimeoutExpired, run
from time import monotonic, sleep
from typing import TypeVar, cast

import pytest

_T = TypeVar("_T")
HOST = "127.0.0.1"


def command(port: int, *args: str) -> str:
    result = run(
        ["redis-cli", "-e", "--raw", "-h", HOST, "-p", str(port), *args],
        capture_output=True,
        check=False,
        text=True,
        timeout=5,
    )
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    return result.stdout.strip()


def _wait(check: Callable[[], _T], ready: Callable[[_T], bool]) -> _T:
    deadline = monotonic() + 25
    last = ""
    while monotonic() < deadline:
        try:
            result = check()
            if ready(result):
                return result
            last = repr(result)
        except RuntimeError as error:
            last = str(error)
        sleep(0.1)
    raise AssertionError(f"Redis topology did not become ready: {last}")


def _ports(count: int) -> list[int]:
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket()) for _ in range(count)]
        for connection in sockets:
            connection.bind((HOST, 0))
        return [connection.getsockname()[1] for connection in sockets]


def _stop(process: Popen[bytes]) -> None:
    process.terminate()
    try:
        process.wait(timeout=3)
    except TimeoutExpired:
        process.kill()
        process.wait(timeout=3)


def _node(
    stack: ExitStack, directory: Path, port: int, *settings: str, sentinel: bool = False
) -> None:
    directory.mkdir()
    configuration = directory / "redis.conf"
    configuration.write_text(
        "\n".join((f"bind {HOST}", f"port {port}", *settings)) + "\n"
    )
    arguments = ["redis-server", configuration.name]
    if sentinel:
        arguments.append("--sentinel")
    with (directory / "redis.log").open("wb") as log:
        process = Popen(arguments, cwd=directory, stdout=log, stderr=STDOUT)
    stack.callback(_stop, process)
    _wait(lambda: command(port, "PING"), lambda reply: reply == "PONG")


def _require_redis_tools() -> None:
    if environ.get("PAPILIO_TEST_REDIS_TOPOLOGIES") != "1":
        pytest.skip(
            "Set PAPILIO_TEST_REDIS_TOPOLOGIES=1 to start disposable Redis servers."
        )
    for tool in ("redis-server", "redis-cli"):
        if which(tool) is None:
            pytest.fail(f"The Redis topology suite requires {tool} on PATH.")


@dataclass(frozen=True)
class Cluster:
    ports: list[int]

    @property
    def url(self) -> str:
        return f"redis://{HOST}:{self.ports[0]}"

    def _primary(self, key: str) -> int:
        slot = int(command(self.ports[0], "CLUSTER", "KEYSLOT", key))
        reply = command(self.ports[0], "--json", "CLUSTER", "SLOTS")
        ranges = cast(list[list[int | list[str | int]]], loads(reply))
        for start, end, primary, *_ in ranges:
            if isinstance(start, int) and isinstance(end, int) and start <= slot <= end:
                assert isinstance(primary, list) and isinstance(primary[1], int)
                return primary[1]
        raise AssertionError(f"No cluster primary serves slot {slot}.")

    def promote_replica(self, key: str) -> None:
        primary = self._primary(key)
        identity = command(primary, "CLUSTER", "MYID")
        replicas = _wait(
            lambda: command(primary, "CLUSTER", "REPLICAS", identity), bool
        )
        address = replicas.splitlines()[0].split()[1]
        replica = int(address.split("@")[0].rsplit(":", maxsplit=1)[1])
        replica_id = command(replica, "CLUSTER", "MYID")
        for port in self.ports:
            _wait(
                lambda port=port: command(port, "CLUSTER", "REPLICAS", identity),
                lambda reply: replica_id in reply,
            )
        _wait(
            lambda: command(replica, "INFO", "replication"),
            lambda reply: "master_link_status:up" in reply,
        )
        command(replica, "CLUSTER", "FAILOVER")
        _wait(lambda: self._primary(key), lambda port: port == replica)


@dataclass(frozen=True)
class Sentinel:
    port: int
    name: str = "papilio"

    def primary_port(self) -> int:
        entries = command(self.port, "SENTINEL", "MASTER", self.name).splitlines()
        primary = dict(zip(entries[::2], entries[1::2], strict=True))
        return int(primary["port"])

    def promote_replica(self) -> None:
        old_primary = self.primary_port()

        def request_promotion() -> bool:
            try:
                command(self.port, "SENTINEL", "FAILOVER", self.name)
            except RuntimeError as error:
                if str(error).startswith("NOGOODSLAVE "):
                    return False
                raise AssertionError(
                    "Sentinel rejected the promotion request."
                ) from error
            return True

        _wait(request_promotion, bool)
        new_primary = _wait(self.primary_port, lambda port: port != old_primary)
        # Redis can still be closing connections to the old primary after Sentinel
        # announces the promotion. Exercise fresh connections once it is a replica.
        replica_state = {
            "role:slave",
            f"master_port:{new_primary}",
            "master_link_status:up",
        }
        _wait(
            lambda: command(old_primary, "INFO", "replication"),
            lambda reply: replica_state.issubset(reply.splitlines()),
        )


@pytest.fixture(scope="module")
def cluster(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Cluster]:
    _require_redis_tools()
    directory = tmp_path_factory.mktemp("cluster")
    ports = _ports(12)
    with ExitStack() as stack:
        for port, bus in zip(ports[:6], ports[6:], strict=True):
            _node(
                stack,
                directory / str(port),
                port,
                "cluster-enabled yes",
                f"cluster-port {bus}",
                "cluster-node-timeout 5000",
                "repl-diskless-sync-delay 0",
                'save ""',
            )
        endpoints = [f"{HOST}:{port}" for port in ports[:6]]
        result = run(
            [
                "redis-cli",
                "--cluster",
                "create",
                *endpoints,
                "--cluster-replicas",
                "1",
                "--cluster-yes",
            ],
            capture_output=True,
            check=False,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        yield Cluster(ports[:6])


@pytest.fixture(scope="module")
def sentinel(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Sentinel]:
    _require_redis_tools()
    directory = tmp_path_factory.mktemp("sentinel")
    primary, replica, observer = _ports(3)
    deployment = Sentinel(observer)
    with ExitStack() as stack:
        _node(
            stack,
            directory / "primary",
            primary,
            "repl-diskless-sync-delay 0",
            'save ""',
        )
        _node(
            stack,
            directory / "replica",
            replica,
            f"replicaof {HOST} {primary}",
            "repl-diskless-sync-delay 0",
            'save ""',
        )
        _node(
            stack,
            directory / "sentinel",
            observer,
            f"sentinel monitor {deployment.name} {HOST} {primary} 1",
            f"sentinel failover-timeout {deployment.name} 10000",
            sentinel=True,
        )
        _wait(
            lambda: command(replica, "INFO", "replication"),
            lambda reply: "master_link_status:up" in reply,
        )
        _wait(
            lambda: command(observer, "SENTINEL", "REPLICAS", deployment.name),
            lambda reply: f"{HOST}:{replica}" in reply,
        )
        yield deployment
