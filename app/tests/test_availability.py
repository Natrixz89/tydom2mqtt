import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from gmqtt import Client
from mqtt import MqttClient as mqtt_module
from mqtt.DiscoveryClient import DiscoveryClient, add_availability

STATUS = "tydom2mqtt/status"


@pytest.fixture
def sent(monkeypatch):
    messages = []
    monkeypatch.setattr(
        Client,
        "publish",
        lambda self, topic, payload=None, **_: messages.append((topic, payload)),
    )
    return messages


def _publish(topic, payload):
    async def run():
        DiscoveryClient("test").publish(topic, payload, qos=0, retain=True)

    asyncio.run(run())


def test_every_discovery_config_gets_the_bridge_availability(sent):
    _publish("homeassistant/cover/tydom/1_2/config", '{"unique_id": "1_2"}')
    config = json.loads(sent[0][1])
    assert config["unique_id"] == "1_2"
    assert config["availability"] == [{"topic": STATUS}]


def test_states_and_entity_removals_are_left_alone(sent):
    _publish("cover/tydom/1_2/current_position", 40)
    _publish("homeassistant/cover/tydom/1_2/config", "")
    assert [payload for _, payload in sent] == [40, ""]


# Home Assistant rejects a config holding both forms of availability
def test_own_availability_is_combined_with_the_bridge():
    config = add_availability({"availability_topic": "t", "availability_template": "x"})
    assert "availability_topic" not in config
    assert "availability_template" not in config
    assert config["availability"] == [
        {"topic": STATUS},
        {"topic": "t", "value_template": "x"},
    ]
    assert config["availability_mode"] == "all"


def _bridge(monkeypatch, grace):
    monkeypatch.setattr(mqtt_module, "OFFLINE_GRACE_PERIOD", grace)
    bridge = mqtt_module.MqttClient(tydom=MagicMock(get_data=AsyncMock()))
    bridge.mqtt_client = MagicMock()
    return bridge


def _statuses(client):
    return [c.args[1] for c in client.publish.call_args_list if c.args[0] == STATUS]


def test_short_hub_loss_is_not_reported(monkeypatch):
    bridge = _bridge(monkeypatch, grace=0.05)

    async def run():
        bridge.set_hub_connected(True)
        bridge.set_hub_connected(False)
        bridge.set_hub_connected(True)
        await asyncio.sleep(0.1)

    asyncio.run(run())
    assert "offline" not in _statuses(bridge.mqtt_client)


def test_long_hub_loss_is_reported_once_until_it_is_back(monkeypatch):
    bridge = _bridge(monkeypatch, grace=0.01)

    async def run():
        bridge.set_hub_connected(True)
        for _ in range(3):  # failed reconnections must not postpone it
            bridge.set_hub_connected(False)
            await asyncio.sleep(0.03)
        bridge.set_hub_connected(True)

    asyncio.run(run())
    assert _statuses(bridge.mqtt_client) == ["online", "offline", "online"]


def test_broker_reconnection_restores_status_and_devices(monkeypatch):
    bridge = _bridge(monkeypatch, grace=30)
    client = MagicMock()

    async def run():
        bridge.set_hub_connected(True)
        bridge.on_connect(client, 0, 0, {})
        await asyncio.sleep(0)

    asyncio.run(run())
    assert _statuses(client) == ["online"]
    bridge.tydom.get_data.assert_awaited_once()


def test_first_connection_does_not_read_the_devices_twice(monkeypatch):
    bridge = _bridge(monkeypatch, grace=30)
    bridge.mqtt_client = None
    asyncio.run(_connect_once(bridge))
    bridge.tydom.get_data.assert_not_awaited()


async def _connect_once(bridge):
    bridge.on_connect(MagicMock(), 0, 0, {})
    await asyncio.sleep(0)
