# Dishka in Taskiq workers

Install `taskiq-dishka` alongside the broker extra. The RabbitMQ example uses a running RabbitMQ instance and a connection string in `PAPILIO_RABBITMQ_URL`.

```bash
python -m pip install '.[taskiq-rabbit,taskiq-dishka]'
```

Declare the handler and provider in `billing_tasks.py`. The leading `FromDishka` parameter is resolved when the worker runs the task. Place `@inject` below the router decorator to expose the remaining parameters as the typed publishing signature.

```python
from dishka import Provider, Scope, provide
from taskiq import TaskiqMessage

from papilio_tasks.taskiq.brokers.rabbit import RabbitRouter
from papilio_tasks.taskiq.dependencies.dishka import FromDishka, inject


class InvoiceService:
    def __init__(self, task_id: str) -> None:
        self.task_id = task_id

    async def issue(self, invoice_id: str) -> None:
        print(f"Issued {invoice_id} in {self.task_id}", flush=True)


class BillingProvider(Provider):
    @provide(scope=Scope.REQUEST)
    def invoice_service(self, message: TaskiqMessage) -> InvoiceService:
        return InvoiceService(message.task_id)


billing = RabbitRouter(queue="papilio-billing")


@billing.task
@inject
async def invoice(service: FromDishka[InvoiceService], /, invoice_id: str) -> None:
    await service.issue(invoice_id)
```

Compose the router in `rabbit_app.py`.

```python
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.rabbit import RabbitApp

rabbit = RabbitApp(
    environ["PAPILIO_RABBITMQ_URL"], exchange="papilio", queue="papilio-billing"
)
rabbit.include_router(billing)
```

Bind the container to the worker in `rabbit_worker.py`. This worker owns the root container and closes it on shutdown. `TaskiqProvider` exposes the delivered message to the request-scoped factory.

```python
from dishka import make_async_container
from taskiq import TaskiqEvents, TaskiqState

from billing_tasks import BillingProvider
from papilio_tasks.taskiq.dependencies.dishka import TaskiqProvider, setup_dishka
from rabbit_app import rabbit

container = make_async_container(BillingProvider(), TaskiqProvider())
broker = setup_dishka(container, rabbit.worker())


@broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
async def close_container(_state: TaskiqState) -> None:
    await container.close()
```

Start `taskiq worker rabbit_worker:broker --workers 1`. Put the sender in `send_invoice.py`.

```python
from asyncio import run

from billing_tasks import invoice
from rabbit_app import rabbit


async def main() -> None:
    async with rabbit.producer() as producer:
        task = await producer.send(invoice, invoice_id="INV-42")
        print(task.task_id)


if __name__ == "__main__":
    run(main())
```

Run `python send_invoice.py`. The worker prints `Issued INV-42 in <task_id>`, using the same task ID printed by the sender.

## Worker scope and ownership

Call `setup_dishka(container, broker)` on the composed broker before execution. Each handler invocation with a `FromDishka` parameter opens a `Scope.REQUEST` child container. Its resources are closed when the handler returns, raises or is cancelled. APP resources can be shared across invocations and live until the application closes the root container. The same setup works with other Papilio task brokers. To configure InMemory, call `setup_dishka` from its broker factory. [Dishka scopes](https://dishka.readthedocs.io/en/latest/advanced/scopes.html)

The worker also resolves multiple `FromDishka` parameters on ordinary registered functions. For typed sends, the `@inject` decorator projects one leading dependency out of the callable signature. A feature can use a request-scoped service that receives several providers through its own constructor. [Dishka context data](https://dishka.readthedocs.io/en/latest/advanced/context.html)
