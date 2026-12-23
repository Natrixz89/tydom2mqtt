import json

from gmqtt import Client, Message

# "online" while both the hub and the broker are connected, "offline" otherwise.
# Outside of "+/tydom/#", which the bridge itself subscribes to.
STATUS_TOPIC = "tydom2mqtt/status"
ONLINE = "online"
OFFLINE = "offline"


def add_availability(config):
    """Tie an entity to the bridge: unavailable when the bridge is offline."""
    availability = [{"topic": STATUS_TOPIC}]
    # Home Assistant refuses "availability_topic" together with "availability"
    if "availability_topic" in config:
        own = {"topic": config.pop("availability_topic")}
        if "availability_template" in config:
            own["value_template"] = config.pop("availability_template")
        availability.append(own)
    return config | {"availability": availability, "availability_mode": "all"}


class DiscoveryClient(Client):
    """MQTT client adding the bridge availability to every discovery config.

    The broker announces the bridge as offline by itself (last will) when the
    connection drops, whatever the reason.
    """

    def __init__(self, client_id):
        super().__init__(
            client_id,
            will_message=Message(STATUS_TOPIC, OFFLINE, qos=1, retain=True),
        )

    def publish(self, message_or_topic, payload=None, qos=0, retain=False, **kwargs):
        if (
            isinstance(message_or_topic, str)
            and message_or_topic.startswith("homeassistant/")
            and message_or_topic.endswith("/config")
            and payload  # an empty payload removes the entity
        ):
            payload = json.dumps(add_availability(json.loads(payload)))
        super().publish(message_or_topic, payload, qos=qos, retain=retain, **kwargs)
