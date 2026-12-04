# Inject Dramatiq actor services with Dishka

Use the [local wheel build and Redis setup](quickstart.md#install-a-broker-and-the-cli). Install the Dishka extra in the process that uses injection.

```bash
python -m pip install './dist/papilio_tasks-4.0.0-py3-none-any.whl[dramatiq-redis,dramatiq-cli,dramatiq-dishka]'
```

## Declare the service and actor in the feature

Save `billing.py`.

```python
from dishka import Provider, Scope

from papilio_tasks.dramatiq import ActorRouter
from papilio_tasks.dramatiq.dependencies.dishka import FromDishka, inject


class Billing:
    async def create(self, order_id: str) -> None:
        print(f"Invoice created for {order_id}", flush=True)


provider = Provider()
provider.provide(Billing, scope=Scope.REQUEST)
router = ActorRouter(queue_name="billing")


@router.actor(max_retries=2)
@inject
async def invoice(billing: FromDishka[Billing], order_id: str) -> None:
    await billing.create(order_id)
```

Place `@inject` directly beneath `@router.actor(...)` and give the actor one leading `FromDishka` parameter. Use a service that receives its own dependencies from Dishka when an actor needs several resources. The publishing signature and queued message contain only `order_id`.

## Configure the worker container

Use the [connection factory from the pipeline guide](pipelines.md#register-actors-and-start-the-worker). Save `worker.py`.

```python
from dishka import make_async_container

from papilio_tasks.dramatiq.dependencies.dishka import setup_dishka

from billing import provider, router
from connection import create_broker

broker = create_broker()
container = make_async_container(provider)
setup_dishka(broker, async_container=container)
broker.include_router(router)
```

```bash
papilio-dramatiq worker run worker:broker --processes 1 --threads 2 --queues billing
```

An async container enables the native `AsyncIO` middleware if needed. For sync actors pass a container made with `make_container()` as `container=...`. A worker that uses both kinds can pass both containers in one call. Each actor attempt opens and closes its own `Scope.REQUEST`, including retries. The worker closes the root containers during shutdown, with async cleanup on the worker event loop. Configure a separate root per worker process; `finalize_container=False` leaves closing to the caller.

## Share a producer in the sending application

Save `send.py`. Add `ProducerProvider` to the sending application's existing async container, or create one as shown here.

```python
from asyncio import run

from dishka import make_async_container

from papilio_tasks.dramatiq import Producer
from papilio_tasks.dramatiq.dependencies.dishka import ProducerProvider

from billing import invoice
from connection import create_broker


async def send() -> None:
    container = make_async_container(ProducerProvider(create_broker))
    try:
        producer = await container.get(Producer)
        await producer.send(invoice, order_id="ORD-42")
    finally:
        await container.close()


if __name__ == "__main__":
    run(send())
```

Run `python send.py` in a second terminal. The worker prints `Invoice created for ORD-42`. The sender's application container owns the producer and its broker. Closing that container waits for any active publish and closes the producer. The worker resolves `Billing` using its own container.
