try:
    from azure.servicebus import ServiceBusMessage, ServiceBusReceivedMessage
    from azure.servicebus.aio import (
        AutoLockRenewer,
        ServiceBusClient,
        ServiceBusReceiver,
        ServiceBusSender,
    )
    from azure.servicebus.amqp import AmqpMessageBodyType
    from taskiq import AckableMessage, AsyncBroker, BrokerMessage, ScheduleSource
except ModuleNotFoundError as error:
    if error.name not in {"azure", "azure.servicebus", "taskiq"}:
        raise
    raise ModuleNotFoundError(
        "The Azure Service Bus broker requires papilio-tasks[taskiq-service-bus].",
        name=error.name,
    ) from error

__all__ = [
    "AckableMessage",
    "AmqpMessageBodyType",
    "AsyncBroker",
    "AutoLockRenewer",
    "BrokerMessage",
    "ScheduleSource",
    "ServiceBusClient",
    "ServiceBusMessage",
    "ServiceBusReceivedMessage",
    "ServiceBusReceiver",
    "ServiceBusSender",
]
