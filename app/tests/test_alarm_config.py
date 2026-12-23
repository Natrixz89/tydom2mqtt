import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

from sensors.Alarm import Alarm


class _FakeGmqtt:
    def __init__(self):
        self.published = {}

    def publish(self, topic, payload, qos=0, retain=False):
        self.published[topic] = payload


class _FakeMqtt:
    def __init__(self):
        self.mqtt_client = _FakeGmqtt()


ATTRIBUTES = {
    "device_id": 1612345678,
    "endpoint_id": 1612345678,
    "id": "1612345678_1612345678",
    "name": "Tyxal Alarm",
    "device_type": "alarm_control_panel",
}


def _published_config(alarm_pin, first_gen=False):
    mqtt = _FakeMqtt()
    mqtt.tydom = MagicMock()
    mqtt.tydom.alarm_uses_data_commands.return_value = first_gen
    alarm = Alarm(
        "disarmed", alarm_pin=alarm_pin, tydom_attributes=ATTRIBUTES, mqtt=mqtt
    )
    asyncio.run(alarm.setup())
    topic = "homeassistant/alarm_control_panel/tydom/1612345678_1612345678/config"
    return json.loads(mqtt.mqtt_client.published[topic])


def test_no_pin_does_not_publish_null_code():
    """Home Assistant rejects "code": null and drops the alarm entity."""
    config = _published_config(alarm_pin=None)
    assert config["code"] == "REMOTE_CODE"
    assert config["code_arm_required"] is True
    assert config["code_disarm_required"] is True


def test_first_generation_unit_is_not_asked_for_a_pin():
    config = _published_config(alarm_pin=None, first_gen=True)
    assert "code" not in config
    assert config["code_arm_required"] is False


def test_code_typed_in_home_assistant_reaches_the_alarm_but_not_the_logs(
    monkeypatch, caplog
):
    from mqtt.MqttClient import MqttClient

    put_state = AsyncMock()
    monkeypatch.setattr(Alarm, "put_alarm_state", put_state)
    client = MqttClient(tydom=MagicMock())
    topic = "alarm_control_panel/tydom/1_2/set_alarm_state"
    with caplog.at_level("DEBUG"):
        asyncio.run(
            client.on_message(
                None, topic, b'{"action": "DISARM", "code": "4321"}', 0, {}
            )
        )
        asyncio.run(client.on_message(None, topic, b"ARM_AWAY", 0, {}))
    typed, raw = (c.kwargs for c in put_state.await_args_list)
    assert (typed["asked_state"], typed["pin"]) == ("DISARM", "4321")
    assert (raw["asked_state"], raw["pin"]) == ("ARM_AWAY", None)
    assert "4321" not in caplog.text


def test_pin_configured_keeps_config_unchanged():
    config = _published_config(alarm_pin="1234")
    assert "code" not in config
    assert config["command_topic"].endswith("/set_alarm_state")


def test_alarm_pin_is_masked_in_debug_log(caplog):
    from tydom.TydomClient import TydomClient

    class _FakeConnection:
        def __init__(self):
            self.sent = []

        async def send(self, data):
            self.sent.append(data)

    client = TydomClient(
        mac="001A25000000",
        password="secret",
        polling_interval=300,
        thermostat_cool_mode_temp_default=26,
        thermostat_heat_mode_temp_default=16,
        host="192.168.1.2",
        alarm_pin="9876",
    )
    client.connection = _FakeConnection()
    with caplog.at_level("DEBUG", logger="tydom.TydomClient"):
        asyncio.run(client.put_alarm_cdata(device_id=1, alarm_id=1, value="ON"))
    assert b'"pwd":"9876"' in client.connection.sent[0]  # still sent to the Tydom
    assert "9876" not in caplog.text  # but never written to the logs
