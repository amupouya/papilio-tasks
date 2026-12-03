# ZeroMQ broker

Install the extra from the checkout. The example runs the publisher and worker on the same host over TCP.

```bash
python -m pip install '.[taskiq-zmq]'
```

Declare the feature tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.zmq import ZeroMQRouter

billing = ZeroMQRouter()


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)
```

Create the shared configuration in `zmq_app.py`.

```python
from functools import partial

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.zmq import ZeroMQApp, ZeroMQBroker

endpoint = "tcp://127.0.0.1:5555"
factory = partial(ZeroMQBroker, zmq_pub_host=endpoint, zmq_sub_host=endpoint)
zmq = ZeroMQApp(broker_factory=factory)
zmq.include_router(billing)
```

Expose the subscriber in `zmq_worker.py`.

```python
from zmq_app import zmq

broker = zmq.worker()
```

Send a task from `send_zmq.py`.

```python
from asyncio import run

from billing_tasks import invoice
from zmq_app import zmq


async def main() -> None:
    async with zmq.producer() as producer:
        await producer.wait_for_worker(timeout=30)
        await producer.send(invoice, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Run `python send_zmq.py`, then start `taskiq worker zmq_worker:broker --workers 1` in another terminal while the publisher waits. The worker prints `Issued INV-42`.

## Connection ownership and delivery

Routers share the publisher endpoint and group tasks by feature. `zmq_pub_host` is the bind address and `zmq_sub_host` is the address the worker connects to. A long-running sender enters `zmq.producer()` once during its lifespan. `wait_for_worker()` waits for the subscription to reach the publisher and raises `TimeoutError` if the deadline expires. [ZeroMQ publisher sockets](https://libzmq.readthedocs.io/en/latest/zmq_socket.html)

Taskiq uses best-effort PUB/SUB delivery. The publisher broadcasts to connected subscribers, so run one worker process per publisher. The readiness check covers the initial subscription. Delivery and execution have no acknowledgement from this transport. [Taskiq ZeroMQ broker](https://taskiq-python.github.io/available-components/brokers.html#zeromqbroker)
