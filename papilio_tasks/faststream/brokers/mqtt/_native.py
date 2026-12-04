try:
    from faststream import AckPolicy
    from faststream.mqtt import MQTTBroker, QoS
    from faststream.mqtt import MQTTRouter as NativeRouter
    from faststream.mqtt.path import build_mqtt_address
    from faststream.types import SendableMessage
    from zmqtt import MQTTClient, PublishProperties, topic_matches
except ImportError as error:
    missing = error if isinstance(error, ModuleNotFoundError) else error.__cause__
    if not isinstance(missing, ModuleNotFoundError) or missing.name not in {
        "faststream",
        "zmqtt",
    }:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-mqtt] to use FastStream with MQTT.",
        name=missing.name,
    ) from error

__all__ = [
    "AckPolicy",
    "MQTTBroker",
    "MQTTClient",
    "NativeRouter",
    "PublishProperties",
    "QoS",
    "SendableMessage",
    "build_mqtt_address",
    "topic_matches",
]
