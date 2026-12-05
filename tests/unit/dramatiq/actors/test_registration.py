from typing import assert_type

import pytest
from dramatiq import Actor, Message
from dramatiq.brokers.stub import StubBroker

from papilio_tasks.dramatiq.actors import Actors, register_actors


def test_actor_groups_register_on_the_selected_broker() -> None:
    billing = Actors(queue_name="billing")
    notifications = Actors(queue_name="mail")

    @billing.actor(max_retries=2)
    def issue_invoice(order_id: str) -> str:
        return order_id

    @notifications.actor(actor_name="send_receipt", queue_name="priority", priority=1)
    async def send_email(*, order_id: str) -> str:
        return order_id

    worker = StubBroker()
    sender = StubBroker()
    assert worker.get_declared_actors() == sender.get_declared_actors() == set()

    register_actors(worker, billing, notifications)
    assert worker.get_declared_actors() == {"issue_invoice", "send_receipt"}
    assert {"billing", "priority"} <= worker.get_declared_queues()

    invoice = issue_invoice.bind(sender)
    email = send_email.bind(sender)
    assert isinstance(invoice, Actor)
    assert_type(invoice.message("ORD-42"), Message[str])
    assert_type(email.message(order_id="ORD-42"), Message[str])
    assert invoice.queue_name == "billing"
    assert invoice.options == {"max_retries": 2}
    assert email.queue_name == "priority"
    assert email.priority == 1
    assert email.broker is sender

    with pytest.raises(ValueError, match="already registered"):
        issue_invoice.bind(worker)


def test_registration_uses_native_middleware_option_validation() -> None:
    jobs = Actors()

    @jobs.actor(max_retries=2)
    def run_job() -> None:
        pass

    broker = StubBroker(middleware=[])
    with pytest.raises(ValueError, match="max_retries"):
        run_job.bind(broker)
    assert broker.get_declared_actors() == set()
