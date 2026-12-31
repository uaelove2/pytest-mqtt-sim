"""Pytest plugin wiring: fixtures, options and the broker handle."""

from __future__ import annotations

import itertools
import os
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Optional

import paho.mqtt.client as mqtt
import pytest

from . import scenario as _scenario
from .assertions import assert_not_published, assert_published
from .broker import MQTTBroker, PublishedMessage, payload_matches, topic_matches
from .device import SimulatedDevice
from .errors import DeviceError, ScenarioError


class BrokerHandle:
    """Uniform view over the built-in broker and an external broker."""

    def __init__(
        self,
        host: str,
        port: int,
        broker: Optional[MQTTBroker] = None,
        spy: Optional["_Spy"] = None,
    ):
        self.host = host
        self.port = port
        self._broker = broker
        self._spy = spy

    @property
    def external(self) -> bool:
        return self._broker is None

    @property
    def published(self) -> list:
        if self._broker is not None:
            return self._broker.published
        assert self._spy is not None
        return self._spy.published

    def messages(self, topic: Optional[str] = None) -> list:
        messages = list(self.published)
        if topic is None:
            return messages
        return [m for m in messages if topic_matches(topic, m.topic)]

    def wait_for_message(
        self,
        topic: str,
        payload: Any = None,
        timeout: float = 2.0,
        since: float = 0.0,
    ) -> Optional[PublishedMessage]:
        deadline = time.time() + timeout
        while True:
            for message in list(self.published):
                if message.at < since:
                    continue
                if topic_matches(topic, message.topic) and payload_matches(
                    message.payload, payload
                ):
                    return message
            if time.time() >= deadline:
                return None
            time.sleep(0.02)

    def clear(self) -> None:
        if self._broker is not None:
            self._broker.clear()
        elif self._spy is not None:
            self._spy.clear()

    def client_ids(self) -> list:
        """Client ids currently connected to the built-in broker."""
        if self._broker is None:
            return []
        return self._broker.client_ids()

    def disconnect_client(self, client_id: str) -> bool:
        """Force-close a client (only supported by the built-in broker)."""
        if self._broker is None:
            raise RuntimeError(
                "disconnect_client() needs the built-in broker; it is not "
                "available with --mqtt-broker"
            )
        return self._broker.disconnect_client(client_id)

    def close(self) -> None:
        if self._broker is not None:
            self._broker.stop()
        if self._spy is not None:
            self._spy.stop()


class _Spy:
    """Passive subscriber that records every message on an external broker."""

    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.published: list = []
        self._lock = threading.Lock()
        self._connected = threading.Event()
        self._client: Optional[mqtt.Client] = None
        self._subscribed = threading.Event()

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code == 0:
            self._connected.set()

    def _on_subscribe(self, client, userdata, mid, reason_code_list, properties) -> None:
        self._subscribed.set()

    def _on_message(self, client, userdata, message) -> None:
        with self._lock:
            self.published.append(
                PublishedMessage(
                    topic=message.topic,
                    payload=bytes(message.payload),
                    qos=message.qos,
                    retain=bool(message.retain),
                    client_id="$spy",
                )
            )

    def start(self) -> "_Spy":
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"pytest-mqtt-sim-spy-{id(self)}",
            protocol=mqtt.MQTTv311,
        )
        client.on_connect = self._on_connect
        client.on_subscribe = self._on_subscribe
        client.on_message = self._on_message
        try:
            client.connect(self.host, self.port, keepalive=30)
        except OSError as exc:
            raise pytest.UsageError(
                f"cannot connect to external MQTT broker {self.host}:{self.port}: {exc}"
            ) from exc
        client.loop_start()
        self._client = client
        if not self._connected.wait(self.timeout):
            client.loop_stop()
            raise pytest.UsageError(
                f"external MQTT broker {self.host}:{self.port} did not answer CONNECT "
                f"within {self.timeout}s"
            )
        self._subscribed.clear()
        client.subscribe("#", qos=1)
        self._subscribed.wait(self.timeout)
        return self

    def clear(self) -> None:
        with self._lock:
            self.published.clear()

    def stop(self) -> None:
        client = self._client
        self._client = None
        if client is None:
            return
        try:
            client.disconnect()
        finally:
            client.loop_stop()


def pytest_addoption(parser) -> None:
    group = parser.getgroup("mqtt-sim")
    group.addoption(
        "--mqtt-broker",
        action="store",
        default=None,
        metavar="HOST:PORT",
        help=(
            "Use an already running MQTT broker instead of the built-in "
            "in-process broker (default: start a temporary broker)."
        ),
    )


def pytest_configure(config) -> None:
    address = config.getoption("--mqtt-broker")
    if address is None:
        return
    host, _, port_text = address.rpartition(":")
    if not host or not port_text.isdigit() or not 0 < int(port_text) < 65536:
        raise pytest.UsageError(
            f"--mqtt-broker must look like HOST:PORT, got {address!r}"
        )


def _resolve_scenario(scenario: Any, request) -> Any:
    """Resolve relative scenario paths against the test file, then cwd."""
    if isinstance(scenario, (str, os.PathLike)):
        path = Path(scenario)
        if not path.is_absolute() and not path.is_file():
            candidate = Path(str(request.path)).parent / path
            if candidate.is_file():
                return candidate
    return scenario


@pytest.fixture(scope="session")
def mqtt_broker(request):
    """A running MQTT broker (built-in by default) recorded for assertions."""
    address = request.config.getoption("--mqtt-broker")
    if address:
        host, _, port_text = address.rpartition(":")
        if not host or not port_text.isdigit():
            raise pytest.UsageError(
                f"--mqtt-broker must look like HOST:PORT, got {address!r}"
            )
        spy = _Spy(host, int(port_text)).start()
        handle = BrokerHandle(host, int(port_text), spy=spy)
    else:
        broker = MQTTBroker().start()
        handle = BrokerHandle(broker.host, broker.port, broker=broker)
    try:
        yield handle
    finally:
        handle.close()


@pytest.fixture
def mqtt_device(mqtt_broker):
    """Factory creating simulated devices connected to the test broker."""
    devices: list = []
    counter = itertools.count(1)

    def factory(
        client_id: Optional[str] = None,
        *,
        keepalive: int = 30,
        connect_timeout: float = 5.0,
        heartbeat_topic: Optional[str] = None,
    ) -> SimulatedDevice:
        if client_id is None:
            client_id = f"sim-device-{next(counter)}"
        device = SimulatedDevice(
            client_id,
            mqtt_broker.host,
            mqtt_broker.port,
            keepalive=keepalive,
            connect_timeout=connect_timeout,
            heartbeat_topic=heartbeat_topic,
        )
        devices.append(device)
        return device

    try:
        yield factory
    finally:
        for device in devices:
            device.close()


@pytest.fixture
def run_scenario(mqtt_broker, request):
    """Run a YAML scenario (path, mapping or step list) against a device."""

    def runner(device: SimulatedDevice, scenario: Any) -> SimulatedDevice:
        return _scenario.run_scenario(device, _resolve_scenario(scenario, request))

    return runner


@pytest.fixture
def mqtt_scenario(mqtt_broker, mqtt_device, request):
    """Load a YAML scenario, build its device and run every step."""

    def runner(scenario: Any, **device_kwargs) -> SimulatedDevice:
        data = _scenario.load_scenario(_resolve_scenario(scenario, request))
        device_config: dict = {}
        if isinstance(data, Mapping):
            raw_config = data.get("device") or {}
            if not isinstance(raw_config, Mapping):
                raise ScenarioError("'device' section of a scenario must be a mapping")
            device_config = dict(raw_config)
        client_id = device_config.pop("client_id", None)
        options = {**device_config, **device_kwargs}
        allowed = {"keepalive", "connect_timeout", "heartbeat_topic"}
        unknown = sorted(set(options) - allowed)
        if unknown:
            raise ScenarioError(f"unknown device option(s): {', '.join(unknown)}")
        device = mqtt_device(client_id, **options)
        return _scenario.run_scenario(device, data)

    return runner
