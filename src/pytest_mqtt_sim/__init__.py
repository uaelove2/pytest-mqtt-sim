"""pytest-mqtt-sim: simulate MQTT devices in pytest."""

from __future__ import annotations

from .assertions import assert_not_published, assert_published
from .broker import MQTTBroker, PublishedMessage, payload_matches, topic_matches
from .device import ReceivedMessage, SimulatedDevice
from .errors import DeviceError, ScenarioError
from .scenario import load_scenario, run_scenario

__version__ = "0.1.0"

__all__ = [
    "DeviceError",
    "MQTTBroker",
    "PublishedMessage",
    "ReceivedMessage",
    "ScenarioError",
    "SimulatedDevice",
    "__version__",
    "assert_not_published",
    "assert_published",
    "load_scenario",
    "payload_matches",
    "run_scenario",
    "topic_matches",
]
