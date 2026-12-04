from typing import assert_type

import pytest

from papilio_tasks.dramatiq import Actor, ActorRouter, Message
from papilio_tasks.dramatiq.brokers.stub import StubBroker


def test_router_registrations_are_independent_and_preserve_actor_options() -> None:
    parent = ActorRouter()
    billing = ActorRouter(queue_name="billing")

    @billing.actor(max_retries=2)
    async def invoice(order_id: str) -> str:
        return f"invoice:{order_id}"

    @billing.actor(queue_name="mail")
    def notify(invoice_id: str) -> None:
        print(invoice_id)

    parent.include_router(billing)
    first = StubBroker()
    second = StubBroker()
    first.include_router(parent)
    second.include_router(parent)

    declared: Actor[[str], str] = invoice
    message = assert_type(invoice.message(order_id="42"), Message[str])
    assert message.actor_name == declared.actor_name == "invoice"
    assert message.queue_name == "billing"
    assert message.kwargs == {"order_id": "42"}
    assert message.message_id != invoice.message("42").message_id
    first_invoice = first.get_actor("invoice")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    second_invoice = second.get_actor("invoice")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    mail_actor = first.get_actor("notify")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    assert first_invoice.options["max_retries"] == 2
    assert first_invoice is not second_invoice
    assert mail_actor.queue_name == notify.queue_name == "mail"


def test_duplicate_registration_leaves_other_actor_names_untouched() -> None:
    first = ActorRouter()
    second = ActorRouter()

    @first.actor(actor_name="invoice")
    def original() -> None:
        pass

    @second.actor()
    def notify() -> None:
        pass

    @second.actor(actor_name="invoice")
    def duplicate() -> None:
        pass

    broker = StubBroker()
    broker.include_router(first)
    with pytest.raises(ValueError, match=original.actor_name):
        broker.include_router(second)

    assert duplicate.actor_name == original.actor_name
    assert notify.actor_name not in broker.get_declared_actors()
