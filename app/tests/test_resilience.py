"""Outages of the hub, the broker or the Delta Dore cloud must not be final."""

import asyncio
import http.client
import json
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import requests
from configuration.Configuration import Configuration
from mqtt import MqttClient as mqtt_module
from tydom import MessageHandler as handler_module
from tydom.MessageHandler import MessageHandler
from tydom.TydomClient import TydomClient


class _Stop(BaseException):
    """Leaves the endless loops under test."""


@pytest.fixture
def main_module(monkeypatch):
    monkeypatch.setenv("TYDOM_MAC", "001A25AABBCC")
    monkeypatch.setenv("TYDOM_PASSWORD", "secret")
    monkeypatch.setenv("TYDOM_IP", "192.168.1.10")
    monkeypatch.delitem(sys.modules, "main", raising=False)
    import main

    yield main
    sys.modules.pop("main", None)


def _client():
    return TydomClient("001A25AABBCC", "secret", 300, 26, 16, host="192.168.1.10")


@pytest.mark.parametrize(
    "error",
    [
        OSError(113, "No route to host"),
        TimeoutError("timed out"),
        ConnectionRefusedError(),
        http.client.RemoteDisconnected("no response"),
    ],
)
def test_listener_keeps_retrying_with_a_growing_delay(main_module, monkeypatch, error):
    client = MagicMock(
        connect=AsyncMock(side_effect=[error] * 8 + [_Stop()]), disconnect=AsyncMock()
    )
    sleep = AsyncMock()
    monkeypatch.setattr(main_module, "tydom_client", client)
    monkeypatch.setattr(main_module, "mqtt_client", MagicMock())
    monkeypatch.setattr(main_module.asyncio, "sleep", sleep)
    with pytest.raises(_Stop):
        asyncio.run(main_module.listen_tydom())
    assert [c.args[0] for c in sleep.await_args_list] == [1, 2, 4, 8, 16, 32, 60, 60]


def test_failed_login_is_raised_to_the_retry_loop(monkeypatch):
    client = _client()
    monkeypatch.setattr(client, "_request_challenge", lambda: None)
    monkeypatch.setattr(
        "tydom.TydomClient.websockets.connect", AsyncMock(side_effect=OSError("gone"))
    )
    with pytest.raises(OSError, match="gone"):
        asyncio.run(client.connect())


def test_polling_survives_an_error(main_module, monkeypatch):
    refresh = AsyncMock(side_effect=[ConnectionError("closed"), None, _Stop()])
    monkeypatch.setattr(main_module.tydom_client, "post_refresh", refresh)
    monkeypatch.setattr(main_module.asyncio, "sleep", AsyncMock())
    with pytest.raises(_Stop):
        asyncio.run(main_module.poll_device_tydom())
    assert refresh.await_count == 3


def test_broker_is_retried_until_it_answers(monkeypatch):
    clients = [MagicMock(disconnect=AsyncMock()) for _ in range(3)]
    for client, result in zip(clients, [OSError("refused"), OSError("refused"), None]):
        client.connect = AsyncMock(side_effect=[result])
    monkeypatch.setattr(mqtt_module, "DiscoveryClient", MagicMock(side_effect=clients))
    monkeypatch.setattr(mqtt_module.asyncio, "sleep", AsyncMock())
    mqtt = mqtt_module.MqttClient()
    asyncio.run(mqtt.connect())
    assert mqtt.mqtt_client is clients[2]
    clients[0].disconnect.assert_awaited_once()
    clients[2].disconnect.assert_not_awaited()


def test_configured_password_is_kept_when_the_cloud_is_down(monkeypatch):
    for key, value in {
        "TYDOM_MAC": "001A25AABBCC",
        "TYDOM_PASSWORD": "secret",
        "DELTADORE_LOGIN": "login",
        "DELTADORE_PASSWORD": "password",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(requests, "get", MagicMock(side_effect=OSError("down")))
    assert Configuration.load().tydom_password == "secret"


def _update(usage, data):
    published = {}
    broker = SimpleNamespace(
        publish=lambda topic, payload, **_: published.__setitem__(topic, payload)
    )
    client = _client()
    handler = MessageHandler(
        b"", client, SimpleNamespace(mqtt_client=broker, tydom=client)
    )
    handler_module.device_type["2_1"] = usage
    handler_module.device_name["2_1"] = "Device"
    elements = [
        {"name": k, "value": v, "validity": "upToDate"} for k, v in data.items()
    ]
    asyncio.run(handler.parse_endpoint_data({"id": 2, "error": 0, "data": elements}, 1))
    return published


@pytest.mark.parametrize(
    "data,expected",
    [
        ({"alarmState": "ON", "alarmMode": "ON"}, "triggered"),
        ({"alarmState": "QUIET", "alarmMode": "ZONE"}, "triggered"),
        ({"alarmState": "DELAYED", "alarmMode": "ON"}, "pending"),
        ({"alarmSOS": True, "alarmMode": "OFF"}, "triggered"),
        ({"alarmSOS": "true", "alarmMode": "OFF"}, "triggered"),
        ({"alarmSOS": False, "alarmState": "OFF", "alarmMode": "ON"}, "armed_away"),
        ({"alarmState": "OFF", "alarmMode": "ZONE"}, "armed_home"),
        ({"alarmState": "OFF", "alarmMode": "PART"}, "armed_home"),
        ({"alarmState": "OFF", "alarmMode": "OFF"}, "disarmed"),
        ({"alarmMode": "MAINTENANCE"}, "disarmed"),
    ],
)
def test_alarm_state(data, expected):
    published = _update("alarm", data)
    assert published["alarm_control_panel/tydom/1_2/state"] == expected


def test_thermostat_belongs_to_a_device():
    published = _update("boiler", {"temperature": 20.0, "setpoint": 21.0})
    config = json.loads(published["homeassistant/climate/tydom/1_2/config"])
    assert config["device"]["identifiers"] == "1_2"
    assert config["device"]["name"] == "Device"


@pytest.mark.parametrize("usage,reads", [("boiler", 1), ("shutter", 0)])
def test_poll_reads_the_devices_when_there_are_thermostats(
    main_module, monkeypatch, usage, reads
):
    client = MagicMock(
        post_refresh=AsyncMock(side_effect=[None, _Stop()]), send_message=AsyncMock()
    )
    monkeypatch.setattr(main_module, "tydom_client", client)
    monkeypatch.setattr(main_module, "device_type", {"2_1": usage})
    monkeypatch.setattr(main_module.asyncio, "sleep", AsyncMock())
    with pytest.raises(_Stop):
        asyncio.run(main_module.poll_device_tydom())
    assert client.send_message.await_count == reads
