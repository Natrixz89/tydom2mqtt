import asyncio
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from tydom.MessageHandler import MessageHandler

PUSH = b"PUT /devices/data HTTP/1.1"


def _published(value, incoming=PUSH, validity="upToDate"):
    publisher = Mock()
    handler = MessageHandler(
        incoming, SimpleNamespace(cmd_prefix=""), SimpleNamespace(mqtt_client=publisher)
    )
    data = [{"name": "action", "value": value, "validity": validity}]
    asyncio.run(handler.parse_endpoint_data({"id": 456, "error": 0, "data": data}, 123))
    return publisher.publish


@pytest.mark.parametrize(
    "value,event", [("TOGGLE", "press_end"), ("TOGGLE_LONG", "long_press_end")]
)
def test_transmitter_action_is_forwarded_without_retain(value, event):
    publish = _published(value)
    publish.assert_called_once()
    args, kwargs = publish.call_args
    assert args[0] == "tydom/123/endpoints/456/data/action"
    assert json.loads(args[1]) == {
        "name": "action",
        "value": value,
        "event_type": event,
    }
    assert kwargs == {"qos": 0, "retain": False}


@pytest.mark.parametrize(
    "value,incoming,validity",
    [
        ("IDLE", PUSH, "upToDate"),
        ("TOGGLE", b"HTTP/1.1 200 OK", "upToDate"),
        ("TOGGLE", PUSH, "invalid"),
    ],
)
def test_idle_polled_or_invalid_action_is_not_forwarded(value, incoming, validity):
    _published(value, incoming, validity).assert_not_called()
