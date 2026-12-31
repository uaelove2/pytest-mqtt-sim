import time

import pytest

from pytest_mqtt_sim import (
    DeviceError,
    MQTTBroker,
    SimulatedDevice,
    payload_matches,
    topic_matches,
)


@pytest.fixture
def broker():
    server = MQTTBroker().start()
    yield server
    server.stop()


@pytest.fixture
def make_device(broker):
    devices = []

    def factory(client_id):
        device = SimulatedDevice(client_id, broker.host, broker.port).connect()
        devices.append(device)
        return device

    yield factory
    for device in devices:
        device.close()


def wait_until(predicate, timeout=2.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def test_broker_starts_on_loopback(broker):
    assert broker.host == "127.0.0.1"
    assert isinstance(broker.port, int) and broker.port > 0


def test_connect_registers_client(broker, make_device):
    make_device("dev-a")
    assert broker.client_ids() == ["dev-a"]


def test_qos1_publish_is_recorded_with_metadata(broker, make_device):
    device = make_device("dev-a")
    device.publish("sensors/temp", {"celsius": 21.5}, qos=1)
    message = broker.wait_for_message("sensors/temp")
    assert message is not None
    assert message.payload == b'{"celsius":21.5}'
    assert message.qos == 1
    assert message.client_id == "dev-a"
    assert message.json() == {"celsius": 21.5}


def test_qos0_publish_is_recorded(broker, make_device):
    device = make_device("dev-a")
    device.publish("sensors/heartbeat", "tick", qos=0)
    message = broker.wait_for_message("sensors/heartbeat", payload="tick")
    assert message is not None
    assert message.qos == 0


def test_string_and_bytes_payloads(broker, make_device):
    device = make_device("dev-a")
    device.publish("raw/text", "hello", qos=1)
    device.publish("raw/bytes", b"\x01\x02", qos=1)
    assert broker.wait_for_message("raw/text", payload="hello") is not None
    assert broker.wait_for_message("raw/bytes", payload=b"\x01\x02") is not None


def test_subscriber_receives_published_message(broker, make_device):
    publisher = make_device("sensor")
    subscriber = make_device("server")
    subscriber.subscribe("home/kitchen/temp")
    publisher.publish("home/kitchen/temp", {"celsius": 23}, qos=1)
    received = subscriber.wait_for_message("home/kitchen/temp", payload={"celsius": 23})
    assert received.json() == {"celsius": 23}
    assert received.qos == 0


def test_plus_wildcard_matches_single_level(broker, make_device):
    publisher = make_device("sensor")
    subscriber = make_device("server")
    subscriber.subscribe("home/+/temp")
    publisher.publish("home/kitchen/temp", {"celsius": 23})
    publisher.publish("home/kitchen/humidity", {"percent": 51})
    publisher.publish("home/kitchen/extra/temp", {"celsius": 19})
    subscriber.wait_for_message("home/kitchen/temp")
    time.sleep(0.2)
    topics = [message.topic for message in subscriber.messages]
    assert topics == ["home/kitchen/temp"]


def test_hash_wildcard_matches_multiple_levels(broker, make_device):
    publisher = make_device("sensor")
    subscriber = make_device("server")
    subscriber.subscribe("home/#")
    publisher.publish("home", "root")
    publisher.publish("home/a/b", "nested")
    subscriber.wait_for_message("home/a/b")
    subscriber.wait_for_message("home")
    topics = sorted(message.topic for message in subscriber.messages)
    assert topics == ["home", "home/a/b"]


def test_multiple_subscribers_each_receive(broker, make_device):
    publisher = make_device("sensor")
    first = make_device("server-1")
    second = make_device("server-2")
    first.subscribe("alerts/#")
    second.subscribe("alerts/#")
    publisher.publish("alerts/feeder", {"code": "low_food"})
    assert first.wait_for_message("alerts/feeder").json() == {"code": "low_food"}
    assert second.wait_for_message("alerts/feeder").json() == {"code": "low_food"}


def test_retained_message_delivered_to_late_subscriber(broker, make_device):
    publisher = make_device("sensor")
    publisher.publish("status/feeder", {"online": True}, retain=True)
    subscriber = make_device("late-subscriber")
    subscriber.subscribe("status/feeder")
    received = subscriber.wait_for_message("status/feeder", payload={"online": True})
    assert received.retain is True


def test_retained_message_cleared_by_empty_payload(broker, make_device):
    publisher = make_device("sensor")
    publisher.publish("status/feeder", {"online": True}, retain=True)
    publisher.publish("status/feeder", b"", retain=True)
    subscriber = make_device("late-subscriber")
    subscriber.subscribe("status/feeder")
    with pytest.raises(DeviceError):
        subscriber.wait_for_message("status/feeder", timeout=0.3)


def test_abrupt_disconnect_removes_client(broker, make_device):
    device = make_device("dev-a")
    device.disconnect(abrupt=True)
    assert device.connected is False
    assert wait_until(lambda: "dev-a" not in broker.client_ids())
    assert broker.client_ids() == []


def test_reconnect_after_abrupt_disconnect(broker, make_device):
    device = make_device("dev-a")
    device.disconnect(abrupt=True)
    assert wait_until(lambda: "dev-a" not in broker.client_ids())
    device.reconnect()
    assert device.connected is True
    device.publish("after/reconnect", {"ok": True})
    message = broker.wait_for_message("after/reconnect", payload={"ok": True})
    assert message is not None
    assert message.client_id == "dev-a"


def test_broker_can_force_disconnect_client(broker, make_device):
    device = make_device("dev-a")
    assert broker.disconnect_client("dev-a") is True
    assert broker.disconnect_client("dev-a") is False
    assert wait_until(lambda: device.connected is False)
    assert wait_until(lambda: "dev-a" not in broker.client_ids())


def test_unsubscribe_stops_delivery(broker, make_device):
    publisher = make_device("sensor")
    subscriber = make_device("server")
    subscriber.subscribe("events/#")
    subscriber.unsubscribe("events/#")
    publisher.publish("events/one", {"n": 1})
    publisher.publish("events/two", {"n": 2})
    time.sleep(0.2)
    assert subscriber.messages == []


@pytest.mark.parametrize(
    ("topic_filter", "topic", "expected"),
    [
        ("a/b", "a/b", True),
        ("a/b", "a/c", False),
        ("a/+", "a/b", True),
        ("a/+", "a/b/c", False),
        ("+", "a", True),
        ("a/#", "a", True),
        ("a/#", "a/b/c", True),
        ("#", "any/topic", True),
        ("sensors/+/temp", "sensors/kitchen/temp", True),
        ("sensors/+/temp", "sensors/kitchen/humidity", False),
        ("#", "$SYS/broker/load", False),
        ("a/b/", "a/b", False),
    ],
)
def test_topic_matching_rules(topic_filter, topic, expected):
    assert topic_matches(topic_filter, topic) is expected


@pytest.mark.parametrize(
    ("actual", "expected", "result"),
    [
        (b'{"code": 12, "msg": "low"}', "low", False),
        (b'{"code": 12, "msg": "low"}', {"code": 12}, True),
        (b'{"code": 12, "msg": "low"}', {"code": 12, "msg": "low"}, True),
        (b'{"code": 12, "msg": "low"}', {"code": 13}, False),
        (b"hello", "hello", True),
        (b'{"a": 1}', '{"a": 1}', True),
        (b"\x00\x01", b"\x00\x01", True),
        (b"anything", None, True),
        (b"true", True, True),
        (b"3", 3, True),
        (b"not-json", {"a": 1}, False),
    ],
)
def test_payload_matching_rules(actual, expected, result):
    assert payload_matches(actual, expected) is result
