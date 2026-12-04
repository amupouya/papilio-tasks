from collections.abc import Generator
from contextlib import contextmanager
from os import environ
from pathlib import Path
from subprocess import STDOUT, Popen, TimeoutExpired, run
from sys import executable
from sysconfig import get_path
from time import monotonic, sleep
from uuid import uuid4

_APPLICATION = """\
from asyncio import run
from collections.abc import AsyncIterator
from os import environ

from dishka import Provider, Scope, provide
from sqlalchemy import MetaData
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp, RabbitEvent, RabbitExchange, RabbitQueue, RabbitRouter,
)
from papilio_tasks.faststream.dependencies.dishka import FromDishka
from papilio_tasks.faststream.middlewares import BaseMiddleware
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table

prefix = environ["TEST_PREFIX"]
rabbit_url = environ["PAPILIO_TEST_RABBITMQ_URL"]
dsn = make_url(environ["PAPILIO_TEST_POSTGRESQL_DSN"]).set(drivername="postgresql+asyncpg")
engine = create_async_engine(dsn)
sessions = async_sessionmaker(engine)
metadata = MetaData()
table = make_outbox_table(metadata, table_name=f"outbox_{prefix}")
outbox = PostgresOutbox(table=table)
exchange = RabbitExchange(prefix, auto_delete=True)
queue = RabbitQueue(f"{prefix}.billing", routing_key="placed", auto_delete=True)
event = RabbitEvent(str, name="orders.placed", exchange=exchange, routing_key="placed")
router = RabbitRouter(queue=queue)

class Billing:
    def invoice(self, order_id: str) -> None:
        print(f"Invoiced {order_id}", flush=True)

class BillingProvider(Provider):
    @provide(scope=Scope.APP)
    async def billing(self) -> AsyncIterator[Billing]:
        try:
            yield Billing()
        finally:
            print("Billing service closed", flush=True)

class ObserveDelivery(BaseMiddleware):
    async def on_receive(self) -> None:
        print("Billing worker received delivery", flush=True)

@router.subscriber(event)
async def invoice(order_id: str, billing: FromDishka[Billing]) -> None:
    billing.invoice(order_id)

worker = RabbitApp(rabbit_url)
worker.include_router(router)
worker.add_middleware(ObserveDelivery)
worker.use_dishka(BillingProvider())
publisher = RabbitApp(rabbit_url)
relay = outbox.create_relay(engine, target=publisher)

async def seed() -> None:
    try:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
        async with sessions.begin() as session:
            await outbox.writer(session).publish(event, "ORD-42")
    finally:
        await engine.dispose()

async def cleanup() -> None:
    try:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)
    finally:
        await engine.dispose()

if __name__ == "__main__":
    run(seed())
"""


@contextmanager
def _process(
    group: str, target: str, directory: Path, env: dict[str, str]
) -> Generator[tuple["Popen[bytes]", Path]]:
    cli = Path(get_path("scripts"), "papilio-faststream")
    output = directory / f"{group}.log"
    with output.open("wb") as stream:
        args = [str(cli), group, "run", target, "--log-level", "info"]
        with Popen(args, cwd=directory, env=env, stdout=stream, stderr=STDOUT) as proc:
            try:
                yield proc, output
            finally:
                if proc.poll() is None:
                    proc.terminate()
                try:
                    proc.wait(timeout=10)
                except TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


def _wait(proc: "Popen[bytes]", output: Path, marker: str) -> None:
    deadline = monotonic() + 15
    while monotonic() < deadline:
        if marker in output.read_text():
            return
        if proc.poll() is not None:
            break
        sleep(0.05)
    raise AssertionError(output.read_text())


def test_faststream_cli_runs_worker_and_outbox_as_separate_processes(
    tmp_path: Path, rabbit_url: str, postgres_dsn: str
) -> None:
    (tmp_path / "orders.py").write_text(_APPLICATION)
    env = {
        **environ,
        "PAPILIO_TEST_RABBITMQ_URL": rabbit_url,
        "PAPILIO_TEST_POSTGRESQL_DSN": postgres_dsn,
        "TEST_PREFIX": f"cli_{uuid4().hex[:12]}",
        "FASTSTREAM_CLI_RICH_MODE": "none",
    }

    try:
        run([executable, "orders.py"], cwd=tmp_path, env=env, check=True, timeout=15)
        with _process("worker", "orders:worker", tmp_path, env) as (worker, worker_log):
            _wait(worker, worker_log, "FastStream app started successfully")
            relay_process = _process("outbox", "orders:relay", tmp_path, env)
            with relay_process as (relay, relay_log):
                _wait(relay, relay_log, "FastStream app started successfully")
                _wait(worker, worker_log, "Invoiced ORD-42")
                assert "Billing worker received delivery" in worker_log.read_text()
            assert relay.returncode == 0, relay_log.read_text()
            assert "\x1b[" not in relay_log.read_text()
        assert worker.returncode == 0, worker_log.read_text()
        assert worker_log.read_text().count("Billing service closed") == 1
        assert "\x1b[" not in worker_log.read_text()
    finally:
        cleanup = [
            executable,
            "-c",
            "from asyncio import run; from orders import cleanup; run(cleanup())",
        ]
        run(cleanup, cwd=tmp_path, env=env, check=True, timeout=15)
