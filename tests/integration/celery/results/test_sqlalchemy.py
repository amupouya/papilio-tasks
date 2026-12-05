from pathlib import Path
from subprocess import run
from sys import executable


def test_celery_reopens_and_forgets_a_sqlalchemy_result(tmp_path: Path) -> None:
    verification = """\
from celery.contrib.testing.worker import start_worker
from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter

backend = "db+sqlite:///results.sqlite"
router = InMemoryRouter(queue="reporting")

@router.task
def report(name: str) -> dict[str, str]:
    return {"name": name}

with InMemoryApp(backend=backend) as app:
    app.include_router(router)
    with start_worker(app, pool="solo", perform_ping_check=False, shutdown_timeout=10):
        result = report.delay("invoice")
        assert result.get(timeout=8) == {"name": "invoice"}
        task_id = result.id

with InMemoryApp(backend=backend) as reader:
    stored = reader.AsyncResult(task_id)
    assert stored.get(timeout=8) == {"name": "invoice"}
    stored.forget()
    assert reader.AsyncResult(task_id).state == "PENDING"
"""
    verified = run(
        [executable, "-c", verification],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=25,
    )
    assert verified.returncode == 0, verified.stderr
