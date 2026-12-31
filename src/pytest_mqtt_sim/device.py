"""A simulated MQTT device driven by paho-mqtt."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Optional

import paho.mqtt.client as mqtt

from .broker import payload_matches, topic_matches
from .errors import DeviceError


def encode_payload(payload: Any) -> bytes:
    """Turn a Python value into the bytes that are sent over MQTT."""
    if payload is None:
        return b""
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, bytearray):
        return bytes(payload)
    if isinstance(payload, str):
        return payload.encode("utf-8")
    if isinstance(payload, (dict, list, tuple, bool, int, float)):
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    raise TypeError(f"unsupported payload type: {type(payload).__name__}")


@dataclass
class PublishedRecord:
    """A message the simulated device has published."""

    topic: str
    payload: bytes
    qos: int = 0
    retain: bool = False
    duplicate: bool = False
    at: float = field(default_factory=time.time)

    @property
    def text(self) -> str:
        return self.payload.decode("utf-8", "replace")

    def json(self) -> Any:
        return json.loads(self.payload.decode("utf-8"))


@dataclass
class ReceivedMessage:
    """A message the simulated device has received from the broker."""

    topic: str
    payload: bytes
    qos: int = 0
    retain: bool = False
    at: float = field(default_factory=time.time)

    @property
    def text(self) -> str:
        return self.payload.decode("utf-8", "replace")

    def json(self) -> Any:
        return json.loads(self.payload.decode("utf-8"))


class SimulatedDevice:
    """An MQTT device that can connect, publish, subscribe and drop offline.

    Args:
        client_id: MQTT client identifier, also used as ``{client_id}`` in
            scenario topic templates.
        host: Broker host name.
        port: Broker port.
        keepalive: MQTT keepalive in seconds.
        connect_timeout: Seconds to wait for CONNACK.
        heartbeat_topic: Default topic used by :meth:`heartbeat`.
    """

    def __init__(
        self,
        client_id: str,
        host: str = "127.0.0.1",
        port: int = 1883,
        *,
        keepalive: int = 30,
        connect_timeout: float = 5.0,
        heartbeat_topic: Optional[str] = None,
    ):
        self.client_id = client_id
        self.host = host
        self.port = port
        self.keepalive = keepalive
        self.connect_timeout = connect_timeout
        self.heartbeat_topic = heartbeat_topic or f"devices/{client_id}/heartbeat"
        self.published: list = []
        self.messages: list = []
        self._client = None
        self._connected = False
        self._connected_event = threading.Event()
        self._disconnected_event = threading.Event()
        self._subscribed_event = threading.Event()
        self._unsubscribed_event = threading.Event()
        self._condition = threading.Condition()
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._heartbeat_seq = 0
        self._lock = threading.RLock()

    # -- state -------------------------------------------------------------
    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def state(self) -> str:
        return "connected" if self._connected else "disconnected"

    # -- paho callbacks ----------------------------------------------------
    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code == 0:
            self._connected = True
            self._connected_event.set()
            self._disconnected_event.clear()
        else:  # pragma: no cover - only hit with an unreachable broker
            self._connected = False

    def _on_disconnect(
        self, client, userdata, disconnect_flags, reason_code, properties
    ) -> None:
        self._connected = False
        self._disconnected_event.set()

    def _on_subscribe(self, client, userdata, mid, reason_code_list, properties) -> None:
        self._subscribed_event.set()

    def _on_unsubscribe(
        self, client, userdata, mid, reason_code_list, properties
    ) -> None:
        self._unsubscribed_event.set()

    def _on_message(self, client, userdata, message) -> None:
        received = ReceivedMessage(
            topic=message.topic,
            payload=bytes(message.payload),
            qos=message.qos,
            retain=bool(message.retain),
        )
        with self._condition:
            self.messages.append(received)
            self._condition.notify_all()

    # -- lifecycle ---------------------------------------------------------
    def connect(self, timeout: Optional[float] = None) -> "SimulatedDevice":
        """Connect to the broker and wait for CONNACK."""
        timeout = self.connect_timeout if timeout is None else timeout
        with self._lock:
            if self._connected and self._client is not None:
                return self
            self._connected_event.clear()
            self._disconnected_event.clear()
            client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2,
                client_id=self.client_id,
                protocol=mqtt.MQTTv311,
                clean_session=True,
            )
            client.on_connect = self._on_connect
            client.on_disconnect = self._on_disconnect
            client.on_subscribe = self._on_subscribe
            client.on_unsubscribe = self._on_unsubscribe
            client.on_message = self._on_message
            try:
                client.connect(self.host, self.port, keepalive=self.keepalive)
            except OSError as exc:
                raise DeviceError(
                    f"device {self.client_id!r} could not connect to "
                    f"{self.host}:{self.port}: {exc}"
                ) from exc
            client.loop_start()
            self._client = client
            if not self._connected_event.wait(timeout):
                client.loop_stop()
                self._client = None
                raise DeviceError(
                    f"device {self.client_id!r} did not receive CONNACK within "
                    f"{timeout:.1f}s"
                )
        return self

    def disconnect(self, abrupt: bool = False, timeout: float = 2.0) -> None:
        """Disconnect the device.

        ``abrupt=True`` closes the TCP socket without a DISCONNECT packet,
        which is what a powered-off or out-of-range device looks like.
        """
        self.stop_heartbeat()
        with self._lock:
            client = self._client
            self._client = None
            self._connected = False
            if client is None:
                self._connected_event.clear()
                return
            if abrupt:
                try:
                    client.loop_stop()
                finally:
                    try:
                        client._sock_close()  # noqa: SLF001 - no public equivalent
                    except Exception:  # pragma: no cover - defensive
                        pass
            else:
                self._disconnected_event.clear()
                client.disconnect()
                self._disconnected_event.wait(timeout)
                client.loop_stop()
            self._connected_event.clear()

    def reconnect(self, timeout: Optional[float] = None) -> "SimulatedDevice":
        """Disconnect gracefully if needed and connect again."""
        if self.connected or self._client is not None:
            self.disconnect(abrupt=False)
        return self.connect(timeout)

    def close(self) -> None:
        """Stop heartbeats and disconnect; safe to call multiple times."""
        try:
            self.disconnect(abrupt=False)
        except Exception:  # pragma: no cover - best effort cleanup
            self._connected = False
            self._client = None

    def _require_client(self):
        client = self._client
        if client is None or not self._connected:
            raise DeviceError(
                f"device {self.client_id!r} is not connected; call connect() first"
            )
        return client

    # -- publishing --------------------------------------------------------
    def publish(
        self,
        topic: str,
        payload: Any = None,
        *,
        qos: int = 1,
        retain: bool = False,
        duplicate: bool = False,
        times: Optional[int] = None,
        timeout: float = 5.0,
    ) -> PublishedRecord:
        """Publish ``payload`` to ``topic``.

        With ``duplicate=True`` the exact same message is sent ``times``
        times (twice by default) to simulate a device retransmitting a report.
        """
        client = self._require_client()
        if qos not in (0, 1):
            raise DeviceError("only QoS 0 and 1 are supported")
        data = encode_payload(payload)
        count = times if times is not None else (2 if duplicate else 1)
        if count < 1:
            raise DeviceError("times must be at least 1")
        record = PublishedRecord(
            topic=topic,
            payload=data,
            qos=qos,
            retain=retain,
            duplicate=duplicate or count > 1,
        )
        for _ in range(count):
            info = client.publish(topic, payload=data, qos=qos, retain=retain)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                raise DeviceError(
                    f"publishing to {topic!r} failed with rc={info.rc}"
                )
            if qos > 0:
                info.wait_for_publish(timeout)
                if not info.is_published():
                    raise DeviceError(
                        f"publish to {topic!r} was not acknowledged within {timeout}s"
                    )
            with self._lock:
                self.published.append(record)
        return record

    # -- subscribing -------------------------------------------------------
    def subscribe(self, topic: str, qos: int = 1, timeout: float = 2.0) -> None:
        """Subscribe to ``topic`` and wait for SUBACK."""
        client = self._require_client()
        self._subscribed_event.clear()
        result, _mid = client.subscribe(topic, qos=min(qos, 1))
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise DeviceError(f"subscribing to {topic!r} failed with rc={result}")
        self._subscribed_event.wait(timeout)

    def unsubscribe(self, topic: str, timeout: float = 2.0) -> None:
        """Unsubscribe from ``topic`` and wait for UNSUBACK."""
        client = self._require_client()
        self._unsubscribed_event.clear()
        result, _mid = client.unsubscribe(topic)
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise DeviceError(f"unsubscribing from {topic!r} failed with rc={result}")
        self._unsubscribed_event.wait(timeout)

    def wait_for_message(
        self,
        topic: Optional[str] = None,
        payload: Any = None,
        timeout: float = 3.0,
        since_index: int = 0,
    ) -> ReceivedMessage:
        """Wait until a matching message is received or raise ``DeviceError``."""
        deadline = time.time() + timeout
        with self._condition:
            while True:
                for message in self.messages[since_index:]:
                    if topic is not None and not topic_matches(topic, message.topic):
                        continue
                    if not payload_matches(message.payload, payload):
                        continue
                    return message
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                self._condition.wait(min(remaining, 0.05))
        received = [f"{m.topic} -> {m.text!r}" for m in self.messages[since_index:]]
        raise DeviceError(
            f"device {self.client_id!r} did not receive a matching message on "
            f"{topic or 'any topic'} within {timeout}s; received: "
            f"{received or '(nothing)'}"
        )

    # -- heartbeat ---------------------------------------------------------
    def _heartbeat_payload(self, payload: Any, seq: int) -> Any:
        if payload is not None:
            return payload
        return {"client_id": self.client_id, "seq": seq, "ts": round(time.time(), 3)}

    def heartbeat(
        self,
        topic: Optional[str] = None,
        *,
        interval: float = 0.5,
        count: int = 3,
        payload: Any = None,
        qos: int = 0,
    ) -> None:
        """Publish ``count`` heartbeats, sleeping ``interval`` between them."""
        topic = topic or self.heartbeat_topic
        if count < 0:
            raise DeviceError("count must not be negative")
        for index in range(count):
            self._heartbeat_seq += 1
            self.publish(
                topic,
                self._heartbeat_payload(payload, self._heartbeat_seq),
                qos=qos,
            )
            if index < count - 1:
                time.sleep(interval)

    def start_heartbeat(
        self,
        topic: Optional[str] = None,
        *,
        interval: float = 0.5,
        payload: Any = None,
        qos: int = 0,
    ) -> None:
        """Start publishing heartbeats in a background thread."""
        self.stop_heartbeat()
        topic = topic or self.heartbeat_topic
        self._heartbeat_stop.clear()

        def _run() -> None:
            while not self._heartbeat_stop.is_set():
                if self.connected:
                    self._heartbeat_seq += 1
                    try:
                        self.publish(
                            topic,
                            self._heartbeat_payload(payload, self._heartbeat_seq),
                            qos=qos,
                        )
                    except DeviceError:  # pragma: no cover - device went offline
                        pass
                if self._heartbeat_stop.wait(interval):
                    break

        self._heartbeat_thread = threading.Thread(
            target=_run, name=f"pytest-mqtt-sim-hb-{self.client_id}", daemon=True
        )
        self._heartbeat_thread.start()

    def stop_heartbeat(self) -> None:
        self._heartbeat_stop.set()
        thread = self._heartbeat_thread
        if thread is not None:
            thread.join(timeout=5)
            self._heartbeat_thread = None

    def __repr__(self) -> str:  # pragma: no cover - debugging helper
        return (
            f"<SimulatedDevice {self.client_id!r} state={self.state} "
            f"broker={self.host}:{self.port}>"
        )
