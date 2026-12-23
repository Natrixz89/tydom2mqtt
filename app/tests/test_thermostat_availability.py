import asyncio
import json
from types import SimpleNamespace

import pytest
from sensors import Boiler as boiler_module
from tydom import MessageHandler as handler_module
from tydom.MessageHandler import MessageHandler
from tydom.TydomClient import TydomClient

OK = "upToDate"
GONE = "expired"
GRACE = 0.05


@pytest.fixture
def hub(monkeypatch):
    monkeypatch.setattr(boiler_module, "THERMOSTAT_GRACE_PERIOD", GRACE)
    monkeypatch.setattr(boiler_module, "_lost_timers", {})
    monkeypatch.setattr(boiler_module, "_availability", {})
    monkeypatch.setattr(boiler_module, "_measures_temperature", set())
    published = {}
    loop = asyncio.new_event_loop()
    broker = SimpleNamespace(
        publish=lambda topic, payload, **_: published.__setitem__(topic, payload)
    )
    client = TydomClient("001A25AABBCC", "x", 300, 26, 16, host="192.168.1.10")

    def send(data, device=1, error=0):
        key = f"2_{device}"
        monkeypatch.setitem(handler_module.device_type, key, "boiler")
        monkeypatch.setitem(handler_module.device_name, key, f"Room {device}")
        elements = [
            {"name": name, "value": value, "validity": validity}
            for name, (value, validity) in data.items()
        ]
        handler = MessageHandler(
            b"", client, SimpleNamespace(mqtt_client=broker, tydom=client)
        )
        loop.run_until_complete(
            handler.parse_endpoint_data(
                {"id": 2, "error": error, "data": elements}, device
            )
        )
        return published.get(f"climate/tydom/{device}_2/availability")

    def after(seconds, device=1):
        loop.run_until_complete(asyncio.sleep(seconds))
        return published.get(f"climate/tydom/{device}_2/availability")

    send.published = published
    send.after = after
    yield send
    loop.close()


def test_grace_period_is_30_minutes():
    assert boiler_module.THERMOSTAT_GRACE_PERIOD == 1800


LOST = {"temperature": (20.0, GONE), "setpoint": (19.0, OK)}


def test_lost_thermostat_goes_offline_after_the_grace_period_and_comes_back(hub):
    assert hub({"temperature": (20.0, OK), "setpoint": (19.0, OK)}) == "online"
    # The hub still knows the setpoint, and repeats the last temperature
    assert hub(LOST) == "online"
    assert hub.after(GRACE * 2) == "offline"
    # Changing the setpoint in the app does not bring the thermostat back
    assert hub({"setpoint": (21.0, OK)}) == "offline"
    assert hub({"temperature": (20.1, OK)}) == "online"


def test_repeated_loss_reports_do_not_restart_the_grace_period(hub):
    hub({"temperature": (20.0, OK)})
    for _ in range(4):
        hub(LOST)
        state = hub.after(GRACE * 0.4)
    assert state == "offline"


def test_short_loss_is_not_reported(hub):
    hub({"temperature": (20.0, OK)})
    hub(LOST)
    assert hub({"temperature": (20.0, OK)}) == "online"
    assert hub.after(GRACE * 2) == "online"


def test_each_thermostat_is_on_its_own(hub):
    hub({"temperature": (20.0, OK)}, device=1)
    hub(LOST, device=3)
    assert hub.after(GRACE * 2, device=3) == "offline"
    assert hub.after(0, device=1) == "online"


def test_thermostat_already_lost_at_startup(hub):
    # Nothing is published yet: the broker keeps the previous availability
    assert hub(LOST) is None
    assert hub.after(GRACE * 2) == "offline"


def test_lost_thermostat_without_a_last_value(hub):
    hub({"temperature": (20.0, OK)})
    hub({"temperature": (None, GONE), "setpoint": (19.0, OK)})
    assert hub.after(GRACE * 2) == "offline"


def test_error_flag_with_a_good_temperature_is_not_an_outage(hub):
    assert hub({"temperature": (20.0, OK)}, error=1) == "online"
    assert hub.after(GRACE * 2) == "online"


def test_error_without_any_good_value(hub):
    hub({}, error=1)
    assert hub.after(GRACE * 2) == "offline"
    assert hub({"thermicLevel": ("ECO", OK)}) == "online"


# Electric heaters driven without a thermostat have no temperature at all
@pytest.mark.parametrize("temperature", [{}, {"temperature": (None, GONE)}])
def test_heater_without_thermostat_is_available(hub, temperature):
    assert hub({"thermicLevel": ("ECO", OK)} | temperature) == "online"


def test_discovery_uses_the_availability_topic(hub):
    hub({"temperature": (20.0, OK), "setpoint": (19.0, OK)})
    config = json.loads(hub.published["homeassistant/climate/tydom/1_2/config"])
    assert config["availability_topic"] == "climate/tydom/1_2/availability"
