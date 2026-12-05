from pathlib import Path
from subprocess import run
from sys import executable


def test_in_memory_worker_runs_a_feature_workflow_and_native_retry(
    tmp_path: Path,
) -> None:
    verification = """\
from celery.contrib.testing.worker import start_worker
from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter
from papilio_tasks.celery.canvas import chain

billing = InMemoryRouter(queue="billing")
reporting = InMemoryRouter(queue="reporting")

@billing.task
def issue(order_id: str) -> str:
    return order_id

@reporting.task(
    bind=True,
    autoretry_for=(TimeoutError,),
    retry_kwargs={"countdown": 0, "max_retries": 1},
)
def report(task, order_id: str) -> list[str | int]:
    if task.request.retries == 0:
        raise TimeoutError("Temporary report failure")
    return [order_id, task.request.delivery_info["routing_key"], task.request.retries]

def invoice_flow(order_id: str):
    return chain(issue.s(order_id), report.s())

with InMemoryApp(backend="cache+memory://") as app:
    app.include_router(billing)
    app.include_router(reporting)
    with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=10):
        assert invoice_flow("ORD-42").apply_async().get(timeout=8) == ["ORD-42", "reporting", 1]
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
