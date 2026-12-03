# RabbitMQ producer with Dishka

Use `RabbitProducerProvider` to share a `RabbitProducer` across handlers that send tasks from the same application process. Install the optional extra from the checkout.

```bash
python -m pip install '.[taskiq-rabbit-dishka]'
```

Start the worker from the [modular RabbitMQ example](brokers.md#compose-a-modular-rabbitmq-worker). Use its `billing_tasks.py` and `task_app.py` with the following `send_with_dishka.py`.

```python
from asyncio import run

from dishka import make_async_container

from billing_tasks import issue_invoice
from papilio_tasks.taskiq.brokers.rabbit import RabbitProducer
from papilio_tasks.taskiq.brokers.rabbit.dishka import RabbitProducerProvider
from task_app import rabbit


async def main() -> None:
    provider = RabbitProducerProvider(rabbit)
    container = make_async_container(provider)
    try:
        async with container() as request:
            producer: RabbitProducer = await request.get(RabbitProducer)
            await producer.send(issue_invoice, invoice_id="INV-42")
    finally:
        await container.close()


if __name__ == "__main__":
    run(main())
```

Run `python send_with_dishka.py`. The worker prints `Issued INV-42`.

In a long-running service, add the provider to the application's async Dishka container. `Scope.APP` opens the producer on first resolution, and subsequent requests reuse it. To open the connections during startup, call `await container.get(RabbitProducer)` in the service lifespan. After handlers finish during shutdown, close the container to release the producer's connections. With a framework integration, use `FromDishka[RabbitProducer]` on handlers that send tasks. [Dishka container documentation](https://dishka.readthedocs.io/en/stable/container/index.html)
