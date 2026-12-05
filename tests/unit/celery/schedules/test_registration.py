import pytest

from papilio_tasks.celery.brokers.memory import InMemoryApp, InMemoryRouter
from papilio_tasks.celery.schedules import Periodic, crontab


def test_module_periodic_entries_are_native_and_app_overrides_take_priority() -> None:
    billing = InMemoryRouter(queue="billing")

    @billing.task(name="billing.refresh", schedule=60)
    def refresh() -> None:
        return

    trigger = crontab(minute="*/5")
    periodic = Periodic(
        trigger, args=("billing",), name="report", options={"queue": "priority"}
    )

    @billing.task(name="billing.report", schedule=periodic)
    def report(section: str) -> str:
        return section

    external = {"task": "billing.refresh", "schedule": 600}
    with InMemoryApp(
        set_as_current=False, beat_schedule={"billing.refresh": external}
    ) as app:
        app.include_router(billing)
        app.include_router(billing)
        entries = app.conf.beat_schedule
        assert entries["billing.refresh"] is external
        assert entries["report"] == {
            "task": "billing.report",
            "schedule": trigger,
            "args": ("billing",),
            "kwargs": {},
            "options": {"queue": "priority"},
        }

        another = InMemoryRouter(queue="other")
        repeated = Periodic(60, name="report")

        @another.task(name="other.report", schedule=repeated)
        def duplicate() -> None:
            return

        with pytest.raises(ValueError, match="Beat entry 'report'"):
            app.include_router(another)
        assert "other.report" not in app.tasks
        assert "other" not in app.amqp.queues
