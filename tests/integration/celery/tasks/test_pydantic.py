from pathlib import Path
from subprocess import run
from sys import executable


def test_native_worker_validates_pydantic_arguments_and_dumps_results(
    tmp_path: Path,
) -> None:
    verification = """\
from celery.contrib.testing.worker import start_worker
from pydantic import BaseModel

from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter


class Order(BaseModel):
    amount: int


class Receipt(BaseModel):
    total: int


router = InMemoryRouter(queue="billing")

@router.task(pydantic=True)
def receipt(order: Order) -> Receipt:
    return Receipt(total=order.amount)

with InMemoryApp(backend="cache+memory://") as app:
    app.include_router(router)
    with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=10):
        assert receipt.delay({"amount": 42}).get(timeout=8) == {"total": 42}
        invalid = receipt.delay({"amount": "invalid"})
        invalid.get(timeout=8, propagate=False)
        assert invalid.failed()
        assert "ValidationError" in invalid.traceback
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert verified.returncode == 0, verified.stderr
