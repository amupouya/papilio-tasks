# Choose a Celery broker

Start with the [modular Redis quickstart](quickstart.md). A feature declares a queue on its router, while the startup module selects a transport and registers the feature with `app.include_router(router)`. Install `celery-cli` alongside the extra for the selected transport. [Installation](../installation.md#install-celery)

Keep queue names stable across deployments. Use a task's `queue=` override for a dedicated destination and `apply_async(queue=...)` for a single send. A worker consuming a selected set of queues must include the destinations it serves. See the [broker installation table](quickstart.md#choose-a-broker-and-result-backend) for all nine profiles.

## RabbitMQ exchanges and queues

Use the `celery-rabbit` extra. Native Kombu exchanges and queues are available from the RabbitMQ module. The following app routes invoices to the `billing` queue using the `orders` topic exchange.

```python
from os import environ

from papilio_tasks.celery.brokers.rabbit import Exchange, Queue, RabbitApp, RabbitRouter

orders = Exchange("orders", type="topic", durable=True)
queue = Queue("billing", exchange=orders, routing_key="orders.billing", durable=True)
router = RabbitRouter(queue=queue)


@router.task()
def invoice(order_id: str) -> str:
    return f"Invoice for {order_id}"


app = RabbitApp(environ["RABBITMQ_URL"], backend="rpc://")
app.include_router(router)
```

Save this as `jobs.py`. Run `papilio-celery worker run jobs:app -Q billing --loglevel=INFO`. From another terminal configured with the same `RABBITMQ_URL`, run `python -c 'from jobs import invoice; print(invoice.delay("ORD-42").get(timeout=10))'`. The sender prints `Invoice for ORD-42`. The `rpc://` backend is suitable for the original sender to read the reply. Choose Redis or another supported result backend for [chords](tasks.md#compose-workflows). [Celery RabbitMQ configuration](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/rabbitmq.html)

## Redis Lists and Sentinel

Use `celery-redis-list` with `RedisListApp` and `RedisListRouter`. Use a `redis://` URL for a standalone Redis server, `rediss://` for TLS, or a semicolon-separated list of `sentinel://` endpoints for Sentinel. `master_name` identifies the Sentinel master. The broker and result backend each have their own transport options. [Celery Redis configuration](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/redis.html)

For Redis broker recovery, set a visibility timeout that accounts for how long a delivery may remain unacknowledged. When Redis serves both roles, use a consistent `visibility_timeout` in `broker_transport_options`, `result_backend_transport_options`, and the app configuration. [Redis visibility timeout](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/redis.html#visibility-timeout)

## Amazon SQS

Use `celery-sqs` with `SQSApp` and `SQSRouter`. For a managed AWS queue, pass `sqs://` to the app and use the AWS credential chain in the worker and sender environments. Set the region in `broker_transport_options`. For existing queues, set `predefined_queues` there and map each Celery queue name to its SQS URL.

Use a `.fifo` queue name for a FIFO destination. Pass `MessageGroupId` and `MessageDeduplicationId` through `apply_async()` when the producer must control grouping and deduplication. Use the broker's queue metrics to monitor SQS delivery. [Celery SQS configuration](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/sqs.html)

## PostgreSQL PGMQ

Use `celery-pgmq` with `PGMQApp` and `PGMQRouter`. Supply a `pgmq://` URL with the target database. When the database already has PGMQ provisioned, set `broker_transport_options={"init_extension": False}`. The exported `Queue` can set `queue_arguments={"x-pgmq-fifo-index": True}` for a FIFO queue. Native send options include `DelaySeconds` and `MessageGroupId`. Configure a separate result backend when you need to retrieve values. [Celery PGMQ configuration](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/pgmq.html)

## Experimental transports

| Transport | App and queue setup | Runtime behavior |
| --- | --- | --- |
| Confluent Kafka | Pass the native `confluentkafka://` URL to `ConfluentApp`. Queue names are Kafka topics. | Run one worker for this transport. [Celery Kafka configuration](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/kafka.html) |
| Google Cloud Pub/Sub | Pass `gcpubsub://projects/PROJECT_ID` to `PubSubApp` and configure Google application credentials. | Install `celery-gcpubsub` in a separate environment from Taskiq YDB. [Celery Pub/Sub configuration](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/gcpubsub.html) |
| ZooKeeper | Pass `zookeeper://HOST:2181/NAMESPACE` to `ZooKeeperApp`. | The native queue removes a message before task execution. A worker crash can lose the task. [Kombu ZooKeeper transport](https://docs.celeryq.dev/projects/kombu/en/stable/reference/kombu.transport.zookeeper.html) |
| Azure Storage Queues | Pass the native `azurestoragequeues://` URL to `AzureStorageQueuesApp`. Use valid Azure queue names and optionally set `queue_name_prefix` in `broker_transport_options`. | Kombu deletes a message before the task finishes, even for a task with late acknowledgement enabled. [Kombu Azure Storage Queues transport](https://docs.celeryq.dev/projects/kombu/en/stable/reference/kombu.transport.azurestoragequeues.html) |

For in-process tests, `InMemoryApp` and `InMemoryRouter` use Kombu's memory transport. Use a shared transport when the worker and sender run as separate processes.
