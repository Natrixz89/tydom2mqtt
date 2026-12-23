"""Devices whose support comes from several pull requests merged together."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from tydom.MessageHandler import MessageHandler


class _Broker:
    def __init__(self):
        self.published = {}

    def publish(self, topic, payload, qos=0, retain=False):
        self.published[topic] = (payload, retain)


def _run(usage, elements):
    broker = _Broker()
    handler = MessageHandler(
        b"", SimpleNamespace(cmd_prefix=""), SimpleNamespace(mqtt_client=broker)
    )
    config = {
        "endpoints": [
            {
                "id_endpoint": 2,
                "id_device": 1,
                "name": "Device",
                "last_usage": usage,
                "first_usage": usage,
            }
        ]
    }
    data = [{"name": k, "value": v, "validity": "upToDate"} for k, v in elements]

    async def scenario():
        await handler.parse_config_data(config)
        await handler.parse_endpoint_data({"id": 2, "error": 0, "data": data}, 1)

    asyncio.run(scenario())
    return broker.published


def _config(published, component, element):
    topic = f"homeassistant/{component}/tydom/{element.lower()}_tydom_1_2/config"
    return json.loads(published[topic][0])


@pytest.mark.parametrize(
    "usage,element,device_class",
    [
        ("sensorDF", "techWaterDefect", "moisture"),
        ("sensorDFR", "techSmokeDefect", "smoke"),
        ("window", "intrusionDetect", "window"),
        ("belmDoor", "intrusionDetect", "door"),
    ],
)
def test_binary_sensor_class(usage, element, device_class):
    config = _config(_run(usage, [(element, False)]), "binary_sensor", element)
    assert config["device_class"] == device_class
    assert "entity_category" not in config


# Home Assistant rejects a door / window class on a text sensor
def test_open_state_text_sensor_has_no_opening_class():
    config = _config(_run("window", [("openState", "LOCKED")]), "sensor", "openState")
    assert config.get("device_class") not in ("door", "window")


def test_ambient_temperature_sensor():
    published = _run("sensorThermo", [("ambientTemperature", "21.5")])
    config = _config(published, "sensor", "ambientTemperature")
    assert config["device_class"] == "temperature"
    assert config["unit_of_measurement"] == "°C"


def test_plug_command_is_not_replayed_by_the_broker():
    published = _run("plug", [("plugCmd", "ON")])
    payload, retained = published["homeassistant/switch/tydom/1_2/config"]
    assert retained is True
    assert json.loads(payload)["retain"] is False
    assert published["plug/tydom/1_2/plug_state"] == ("ON", True)


def test_plug_power_reading_keeps_the_last_state():
    published = _run("plug", [("energyInstantTotElecP", 42)])
    assert "plug/tydom/1_2/plug_state" not in published
