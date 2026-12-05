from unittest.mock import patch

import pytest
from celery.exceptions import NotRegistered

from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitApp, RabbitRouter


def test_include_uses_the_native_registry_and_preserves_route_precedence() -> None:
    router = RabbitRouter(queue="billing")

    @router.task(name="billing.issue")
    def issue(order: int) -> int:
        return order

    app_routes = {"billing.issue": {"queue": "accounting"}}
    with (
        RabbitApp("memory://", set_as_current=False, task_routes=app_routes) as app,
        RabbitApp("memory://", set_as_current=False) as other,
    ):
        app.include_router(router)
        task = app.tasks["billing.issue"]
        app.include_router(router)
        assert app.tasks["billing.issue"] is task
        assert "billing" in app.amqp.queues.consume_from
        assert "billing.issue" not in other.tasks

        with patch("papilio_tasks.celery._tools.declarations.current_app", app):
            app.conf.task_always_eager = True
            assert issue.delay(42).get() == 42

        with (
            patch("papilio_tasks.celery._tools.declarations.current_app", other),
            pytest.raises(NotRegistered, match="billing.issue"),
        ):
            issue.delay(42)

        router = app.amqp.router
        route = router.route({}, "billing.issue")
        explicit = router.route({"queue": "billing"}, "billing.issue")
        assert route["queue"].name == "accounting"
        assert explicit["queue"].name == "billing"


def test_explicit_queue_replaces_a_default_but_rejects_conflicting_topology() -> None:
    first = RabbitRouter(queue="billing")

    @first.task(name="billing.issue")
    def issue() -> None:
        return

    exchange = Exchange("invoices", type="topic")
    queue = Queue("billing", exchange=exchange, routing_key="billing.#")
    explicit = RabbitRouter(queue=queue)

    @explicit.task(name="billing.refund")
    def refund() -> None:
        return

    conflicting = RabbitRouter(queue=Queue("billing", routing_key="different"))

    def notify() -> None:
        return

    conflicting.task(name="billing.notify")(notify)

    @conflicting.task(name="billing.issue")
    def duplicate() -> None:
        return

    with RabbitApp(
        "memory://", set_as_current=False, task_default_queue="billing"
    ) as app:
        app.include_router(first)
        app.include_router(explicit)
        assert app.amqp.queues["billing"].routing_key == "billing.#"

        with pytest.raises(ValueError, match="already registered"):
            app.include_router(conflicting)

        incompatible = RabbitRouter(queue=Queue("billing", routing_key="different"))
        incompatible.task(name="billing.notify")(notify)
        with pytest.raises(ValueError, match="Conflicting declarations"):
            app.include_router(incompatible)

        assert "billing.notify" not in app.tasks
        assert app.amqp.queues["billing"].routing_key == "billing.#"
