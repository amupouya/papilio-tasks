# Retry failed events

Start with the [modular FastStream quickstart](quickstart.md). Configure redelivery where each feature declares its subscriber. Use the `AckPolicy` exported by that transport to set FastStream's native acknowledgement behavior.

## Automatically redeliver on failure

In the quickstart's `billing.py`, add `AckPolicy` to the RabbitMQ imports and set it on the router.

```python
from papilio_tasks.faststream.brokers.rabbit import AckPolicy, RabbitQueue, RabbitRouter

queue = RabbitQueue("papilio.billing", routing_key="placed", auto_delete=True)
router = RabbitRouter(queue=queue, ack_policy=AckPolicy.NACK_ON_ERROR)
```

The original subscriber stays in place. FastStream acknowledges successful processing and sends a negative acknowledgement when the handler raises. RabbitMQ requeues that delivery. Use `ack_policy=` on `router.subscriber(...)` to configure just one subscriber. [FastStream acknowledgement policies](https://faststream.ag2.ai/latest/getting-started/acknowledgement/)

| Transport | Native retry options |
| --- | --- |
| RabbitMQ | Use `NACK_ON_ERROR` for automatic requeue. Use `RabbitRetryQueue` for selected errors, a delivery limit, and dead lettering on a quorum queue. RabbitMQ 4.3+ can apply a fixed delay or linear backoff. |
| NATS JetStream | Set `ConsumerConfig(max_deliver=...)` and `NACK_ON_ERROR` for automatic redelivery with a total delivery limit. Use a delayed negative acknowledgement when the consumer needs to choose a wait. |
| AIOKafka and Confluent Kafka | Set `NACK_ON_ERROR` and a consumer group. FastStream seeks back to the failed offset. The policy supplies neither a retry limit nor a dead-letter destination. |
| Redis Streams | Set `NACK_ON_ERROR` and `StreamSub(..., group=..., consumer=..., claim_min_idle_time=...)` with Redis 8.4+. The idle time is in milliseconds. Use a threshold longer than normal processing so active deliveries have time to finish. |
| Redis Lists, Redis Pub/Sub, Core NATS, and MQTT | These FastStream adapters offer no automatic failed-handler redelivery. MQTT QoS applies to protocol delivery. |

## Set a RabbitMQ retry limit and delay

Use the `RabbitRetryQueue` from the [reliability tutorial](reliability.md#keep-retry-and-deduplication-with-billing). The queue's `retries=2` allows two retries after the first delivery. On RabbitMQ 4.3 and later, `RabbitRetryQueue` requeues with `basic.reject` so the quorum queue counts the failure toward that limit. [RabbitMQ negative acknowledgements](https://www.rabbitmq.com/docs/nack#basic-reject-vs-basic-nack)

For RabbitMQ 4.3 or later, set the delay on the broker. For the tutorial's Docker container and billing queue, run:

```bash
docker exec papilio-events-rabbit rabbitmqctl set_policy --apply-to quorum_queues \
  billing-retry '^papilio\.billing\.reliable$' \
  '{"delayed-retry-type":"failed","delayed-retry-min":1000,"delayed-retry-max":3000}'
```

Start `papilio-faststream worker run reliable_worker:app` and run `python send.py FAIL`. The first retry waits about one second, and the second waits about two seconds. The worker then prints `Dead letter for FAIL`. Set both delay values to `1000` for a fixed one-second delay. A larger maximum enables linear backoff capped at that value. A broker policy can also use `returned` to delay regular `NACK_ON_ERROR` deliveries by the minimum delay. [RabbitMQ delayed retry](https://www.rabbitmq.com/docs/quorum-queues#delayed-retry)

## Delay a JetStream retry on a transient error

For a `NatsEvent` with a JetStream stream, pass `ConsumerConfig(max_deliver=3)` to the durable subscriber to allow three total deliveries. When you need a per-delivery wait, call the native `NatsMessage.nack(delay=...)` from the handler. For example, add this handling to a subscriber that calls `create_invoice`.

```python
from papilio_tasks.faststream.brokers.nats import (
    AckPolicy,
    ConsumerConfig,
    NatsMessage,
)

policy = ConsumerConfig(max_deliver=3)


@router.subscriber(
    order_placed,
    durable="billing",
    pull_sub=True,
    config=policy,
    ack_policy=AckPolicy.NACK_ON_ERROR,
)
async def invoice(event: OrderPlaced, message: NatsMessage) -> None:
    try:
        await create_invoice(event)
    except TimeoutError:
        await message.nack(delay=2.0)
        raise
```

The explicit negative acknowledgement asks JetStream to wait two seconds and preserves the original error for logging. FastStream still acknowledges an ordinary success. JetStream's consumer `backoff` config applies to acknowledgement timeouts. To pick a delay after an explicit negative acknowledgement, use `nack(delay=...)`. JetStream emits a maximum-deliveries advisory after the last failed delivery. [FastStream JetStream acknowledgements](https://faststream.ag2.ai/latest/nats/jetstream/ack/) · [JetStream redelivery behavior](https://docs.nats.io/learn/jetstream/acknowledgment)
