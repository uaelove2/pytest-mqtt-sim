"""A tiny in-process MQTT 3.1.1 broker used by the simulator and its tests.

Only the subset of MQTT that a device simulator needs is implemented:
CONNECT / CONNACK, SUBSCRIBE / SUBACK, UNSUBSCRIBE / UNSUBACK, PUBLISH
(QoS 0 and 1) / PUBACK, PINGREQ / PINGRESP and DISCONNECT. Messages are
delivered to subscribers with QoS 0, which is enough to simulate device
traffic; it is not meant to be a production broker.
"""

from __future__ import annotations

import json
import socket
import socketserver
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

CONNECT = 1
CONNACK = 2
PUBLISH = 3
PUBACK = 4
SUBSCRIBE = 8
SUBACK = 9
UNSUBSCRIBE = 10
UNSUBACK = 11
PINGREQ = 12
PINGRESP = 13
DISCONNECT = 14


@dataclass
class PublishedMessage:
    """A PUBLISH packet observed by the broker."""

    topic: str
    payload: bytes
    qos: int = 0
    retain: bool = False
    dup: bool = False
    client_id: str = ""
    at: float = field(default_factory=time.time)

    @property
    def text(self) -> str:
        return self.payload.decode("utf-8", "replace")

    def json(self) -> Any:
        return json.loads(self.payload.decode("utf-8"))

    def __repr__(self) -> str:  # pragma: no cover - debugging helper
        return (
            f"PublishedMessage(topic={self.topic!r}, payload={self.text!r}, "
            f"qos={self.qos}, retain={self.retain}, dup={self.dup}, "
            f"client_id={self.client_id!r})"
        )


def topic_matches(topic_filter: str, topic: str) -> bool:
    """Return True if ``topic`` matches the MQTT topic ``topic_filter``."""
    if topic_filter.startswith("$") != topic.startswith("$"):
        return False
    filter_levels = topic_filter.split("/")
    topic_levels = topic.split("/")
    for index, level in enumerate(filter_levels):
        if level == "#":
            return True
        if index >= len(topic_levels):
            return False
        if level != "+" and level != topic_levels[index]:
            return False
    return len(filter_levels) == len(topic_levels)


def payload_matches(actual: bytes, expected: Any) -> bool:
    """Compare a received payload against an expected value.

    ``bytes`` and ``str`` are compared literally, JSON objects are compared
    as a subset (only the expected keys have to be present) and anything
    else is compared with the parsed JSON value.
    """
    if expected is None:
        return True
    if isinstance(expected, (bytes, bytearray)):
        return bytes(actual) == bytes(expected)
    if isinstance(expected, str):
        if actual.decode("utf-8", "replace") == expected:
            return True
        try:
            parsed = json.loads(actual.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return False
        if parsed == expected:
            return True
        try:
            return parsed == json.loads(expected)
        except (ValueError, TypeError):
            return False
    try:
        data = json.loads(actual.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return False
    if isinstance(expected, dict) and isinstance(data, dict):
        for key, value in expected.items():
            if key not in data:
                return False
            if not payload_matches(json.dumps(data[key]).encode("utf-8"), value):
                return False
        return True
    return data == expected


def _encode_remaining_length(length: int) -> bytes:
    out = bytearray()
    while True:
        byte = length % 128
        length //= 128
        if length > 0:
            byte |= 0x80
        out.append(byte)
        if length == 0:
            return bytes(out)


def build_packet(packet_type: int, flags: int, body: bytes) -> bytes:
    return bytes([(packet_type << 4) | (flags & 0x0F)]) + _encode_remaining_length(
        len(body)
    ) + body


def _build_publish(
    topic: str,
    payload: bytes,
    qos: int = 0,
    retain: bool = False,
    packet_id: Optional[int] = None,
) -> bytes:
    topic_bytes = topic.encode("utf-8")
    body = len(topic_bytes).to_bytes(2, "big") + topic_bytes
    if qos > 0:
        body += (packet_id or 1).to_bytes(2, "big")
    body += payload
    return build_packet(PUBLISH, (qos & 0x03) << 1 | (1 if retain else 0), body)


def _recv_exact(sock: socket.socket, size: int) -> Optional[bytes]:
    buffer = b""
    while len(buffer) < size:
        chunk = sock.recv(size - len(buffer))
        if not chunk:
            return None
        buffer += chunk
    return buffer


def _read_packet(sock: socket.socket) -> Optional[tuple]:
    first = _recv_exact(sock, 1)
    if not first:
        return None
    first_byte = first[0]
    packet_type = first_byte >> 4
    flags = first_byte & 0x0F
    multiplier = 1
    remaining = 0
    while True:
        encoded = _recv_exact(sock, 1)
        if encoded is None:
            return None
        byte = encoded[0]
        remaining += (byte & 0x7F) * multiplier
        if not byte & 0x80:
            break
        multiplier *= 128
        if multiplier > 128 ** 3:
            raise ValueError("malformed remaining length")
    body = _recv_exact(sock, remaining) if remaining else b""
    if body is None:
        return None
    return packet_type, flags, body


class _ClientConnection:
    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.client_id = ""
        self.subscriptions: dict = {}
        self._send_lock = threading.Lock()
        self.closed = False

    def send(self, data: bytes) -> bool:
        with self._send_lock:
            if self.closed:
                return False
            try:
                self.sock.sendall(data)
                return True
            except OSError:
                self.closed = True
                return False

    def close(self) -> None:
        with self._send_lock:
            self.closed = True
            try:
                self.sock.close()
            except OSError:
                pass


class MQTTBroker:
    """A minimal MQTT 3.1.1 broker that runs in a background thread.

    >>> broker = MQTTBroker().start()
    >>> broker.host, broker.port  # doctest: +ELLIPSIS
    ('127.0.0.1', ...)
    >>> broker.stop()
    """

    def __init__(self, host: str = "127.0.0.1", port: int = 0):
        self._lock = threading.RLock()
        self.published: list = []
        self.retained: dict = {}
        self._connections: dict = {}
        self._pending_connections: set = set()
        self._stop_event = threading.Event()
        self._server = _ThreadedTCPServer((host, port), _BrokerHandler)
        self._server.broker = self
        self.host, self.port = self._server.server_address[0], int(
            self._server.server_address[1]
        )
        self._thread: Optional[threading.Thread] = None

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> "MQTTBroker":
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.05},
            name="pytest-mqtt-sim-broker",
            daemon=True,
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            connections = list(self._connections.values()) + list(
                self._pending_connections
            )
        for connection in connections:
            connection.close()
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def __enter__(self) -> "MQTTBroker":
        return self.start()

    def __exit__(self, *exc_info) -> None:
        self.stop()

    # -- registry ----------------------------------------------------------
    def _add_pending(self, connection: _ClientConnection) -> None:
        with self._lock:
            self._pending_connections.add(connection)

    def _register(self, connection: _ClientConnection) -> None:
        with self._lock:
            self._pending_connections.discard(connection)
            previous = self._connections.get(connection.client_id)
            self._connections[connection.client_id] = connection
        if previous is not None and previous is not connection:
            previous.close()

    def _unregister(self, connection: _ClientConnection) -> None:
        with self._lock:
            self._pending_connections.discard(connection)
            if (
                connection.client_id
                and self._connections.get(connection.client_id) is connection
            ):
                del self._connections[connection.client_id]

    # -- message handling --------------------------------------------------
    def _record(self, message: PublishedMessage) -> None:
        with self._lock:
            self.published.append(message)

    def _retain(self, topic: str, payload: bytes) -> None:
        with self._lock:
            if payload:
                self.retained[topic] = payload
            else:
                self.retained.pop(topic, None)

    def _route(self, message: PublishedMessage) -> None:
        with self._lock:
            connections = list(self._connections.values())
            retained = dict(self.retained)
        for connection in connections:
            for topic_filter in list(connection.subscriptions):
                if topic_matches(topic_filter, message.topic):
                    connection.send(
                        _build_publish(message.topic, message.payload, qos=0)
                    )
                    break

    def _deliver_retained(self, connection: _ClientConnection, topic_filter: str):
        with self._lock:
            retained = list(self.retained.items())
        for topic, payload in retained:
            if topic_matches(topic_filter, topic):
                connection.send(_build_publish(topic, payload, qos=0, retain=True))

    # -- helpers for tests -------------------------------------------------
    def clear(self) -> None:
        with self._lock:
            self.published.clear()

    def messages(self, topic: Optional[str] = None) -> list:
        with self._lock:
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
            with self._lock:
                messages = list(self.published)
            for message in messages:
                if message.at < since:
                    continue
                if topic_matches(topic, message.topic) and payload_matches(
                    message.payload, payload
                ):
                    return message
            if time.time() >= deadline:
                return None
            time.sleep(0.02)

    def disconnect_client(self, client_id: str) -> bool:
        """Force-close the connection of ``client_id`` (device power loss)."""
        with self._lock:
            connection = self._connections.pop(client_id, None)
        if connection is None:
            return False
        connection.close()
        return True

    def client_ids(self) -> list:
        with self._lock:
            return sorted(self._connections)


class _ThreadedTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, handler):
        self.broker = None
        super().__init__(address, handler)


class _BrokerHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        broker: MQTTBroker = self.server.broker
        connection = _ClientConnection(self.request)
        broker._add_pending(connection)
        try:
            while not broker._stop_event.is_set():
                packet = _read_packet(self.request)
                if packet is None:
                    break
                packet_type, flags, body = packet
                if packet_type == CONNECT:
                    self._handle_connect(broker, connection, body)
                elif packet_type == PUBLISH:
                    self._handle_publish(broker, connection, flags, body)
                elif packet_type == SUBSCRIBE:
                    self._handle_subscribe(broker, connection, body)
                elif packet_type == UNSUBSCRIBE:
                    self._handle_unsubscribe(broker, connection, body)
                elif packet_type == PINGREQ:
                    connection.send(build_packet(PINGRESP, 0, b""))
                elif packet_type == DISCONNECT:
                    break
                # PUBACK, PUBREC, ... are accepted and ignored
        except (OSError, ValueError):
            pass
        finally:
            connection.close()
            broker._unregister(connection)

    @staticmethod
    def _handle_connect(broker, connection, body) -> None:
        protocol_length = int.from_bytes(body[0:2], "big")
        index = 2 + protocol_length
        # protocol level (1 byte), connect flags (1 byte), keepalive (2 bytes)
        index += 4
        client_id_length = int.from_bytes(body[index : index + 2], "big")
        index += 2
        client_id = body[index : index + client_id_length].decode("utf-8")
        connection.client_id = client_id or f"anon-{id(connection)}"
        connection.send(build_packet(CONNACK, 0, bytes([0x00, 0x00])))
        broker._register(connection)

    @staticmethod
    def _handle_subscribe(broker, connection, body) -> None:
        index = 2
        packet_id = body[0:2]
        granted = bytearray()
        filters = []
        while index < len(body):
            length = int.from_bytes(body[index : index + 2], "big")
            index += 2
            topic_filter = body[index : index + length].decode("utf-8")
            index += length
            qos = min(body[index], 1)
            index += 1
            connection.subscriptions[topic_filter] = qos
            filters.append(topic_filter)
            granted.append(qos)
        connection.send(build_packet(SUBACK, 0, packet_id + bytes(granted)))
        for topic_filter in filters:
            broker._deliver_retained(connection, topic_filter)

    @staticmethod
    def _handle_unsubscribe(broker, connection, body) -> None:
        index = 2
        packet_id = body[0:2]
        while index < len(body):
            length = int.from_bytes(body[index : index + 2], "big")
            index += 2
            topic_filter = body[index : index + length].decode("utf-8")
            index += length
            connection.subscriptions.pop(topic_filter, None)
        connection.send(build_packet(UNSUBACK, 0, packet_id))

    @staticmethod
    def _handle_publish(broker, connection, flags, body) -> None:
        qos = (flags >> 1) & 0x03
        retain = bool(flags & 0x01)
        dup = bool(flags & 0x08)
        topic_length = int.from_bytes(body[0:2], "big")
        topic = body[2 : 2 + topic_length].decode("utf-8")
        index = 2 + topic_length
        packet_id = None
        if qos > 0:
            packet_id = body[index : index + 2]
            index += 2
        payload = body[index:]
        message = PublishedMessage(
            topic=topic,
            payload=payload,
            qos=qos,
            retain=retain,
            dup=dup,
            client_id=connection.client_id,
        )
        broker._record(message)
        if qos == 1 and packet_id:
            connection.send(build_packet(PUBACK, 0, packet_id))
        if retain:
            broker._retain(topic, payload)
        broker._route(message)
