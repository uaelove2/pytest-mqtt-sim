import time

import pytest

from pytest_mqtt_sim import DeviceError, SimulatedDevice
from pytest_mqtt_sim.device import encode_payload


def wait_for_count(messages_callable, count, timeout=3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if len(messages_callable()) >= count:
            break
        time.sleep(0.02)
    return messages_callable()


def wait_for_count(messages_callable, count, timeout=3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if len(messages_callable()) >= count:
            break
        time.sleep(0.02)
    return messages_callable()


def test_connect_sets_state(mqtt_device):
    device = mqtt_device("feeder-001")
    assert device.state == "disconnected"
    assert device.connected is False
    device.connect()
    assert device.state == "connected"
    assert device.connected is True


def test_connect_is_idempotent(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    assert device.connect() is device
    assert device.connected is True
    assert mqtt_broker.messages() == []


def test_publish_json_is_seen_by_broker(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.publish("devices/feeder-001/status", {"battery": 87, "online": True})
    message = mqtt_broker.wait_for_message("devices/feeder-001/status")
    assert message is not None
    assert message.json() == {"battery": 87, "online": True}
    assert message.client_id == "feeder-001"
    assert message.qos == 1


def test_publish_without_connection_raises(mqtt_device):
    device = mqtt_device("feeder-001")
    with pytest.raises(DeviceError, match="not connected"):
        device.publish("devices/feeder-001/status", {"online": True})


def test_publish_rejects_unsupported_qos(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(DeviceError, match="QoS 0 and 1"):
        device.publish("devices/feeder-001/status", "x", qos=2)


def test_publish_duplicate_sends_the_same_payload_twice(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.publish("devices/feeder-001/feed", {"portion": 2}, duplicate=True)
    messages = mqtt_broker.messages("devices/feeder-001/feed")
    assert [m.payload for m in messages] == [b'{"portion":2}', b'{"portion":2}']
    assert len(device.published) == 2
    assert all(record.duplicate for record in device.published)


def test_publish_times_controls_repetition(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.publish("devices/feeder-001/feed", "retry", duplicate=True, times=3)
    assert len(mqtt_broker.messages("devices/feeder-001/feed")) == 3


def test_publish_rejects_zero_times(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(DeviceError, match="at least 1"):
        device.publish("t", "x", times=0)


def test_heartbeat_publishes_count_messages(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.heartbeat("devices/feeder-001/heartbeat", interval=0.01, count=3)
    messages = wait_for_count(
        lambda: mqtt_broker.messages("devices/feeder-001/heartbeat"), 3
    )
    assert len(messages) == 3
    assert [m.json()["seq"] for m in messages] == [1, 2, 3]
    assert all(m.json()["client_id"] == "feeder-001" for m in messages)


def test_heartbeat_defaults_to_devices_topic(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    assert device.heartbeat_topic == "devices/feeder-001/heartbeat"
    device.heartbeat(interval=0.01, count=1)
    message = mqtt_broker.wait_for_message("devices/feeder-001/heartbeat")
    assert message is not None
    assert message.json()["seq"] == 1


def test_heartbeat_with_custom_payload(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.heartbeat("hb", interval=0.01, count=2, payload="alive", qos=0)
    messages = wait_for_count(lambda: mqtt_broker.messages("hb"), 2)
    assert [m.text for m in messages] == ["alive", "alive"]


def test_start_and_stop_background_heartbeat(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.start_heartbeat("hb/bg", interval=0.05)
    deadline = time.time() + 3
    while len(mqtt_broker.messages("hb/bg")) < 2 and time.time() < deadline:
        time.sleep(0.02)
    device.stop_heartbeat()
    count_after_stop = len(mqtt_broker.messages("hb/bg"))
    time.sleep(0.2)
    assert count_after_stop >= 2
    assert len(mqtt_broker.messages("hb/bg")) == count_after_stop


def test_negative_heartbeat_count_raises(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(DeviceError, match="negative"):
        device.heartbeat(count=-1)


def test_subscribe_and_wait_for_message(mqtt_device, mqtt_broker):
    server = mqtt_device("server").connect()
    device = mqtt_device("feeder-001").connect()
    server.subscribe("devices/+/command")
    device.publish("devices/feeder-001/command", {"action": "feed", "portion": 2})
    received = server.wait_for_message("devices/feeder-001/command", {"action": "feed"})
    assert received.json()["portion"] == 2


def test_wait_for_message_timeout_lists_received(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    device.subscribe("devices/feeder-001/command")
    with pytest.raises(DeviceError, match="did not receive"):
        device.wait_for_message("devices/feeder-001/command", timeout=0.15)


def test_disconnect_then_publish_raises(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    device.disconnect()
    assert device.connected is False
    with pytest.raises(DeviceError, match="not connected"):
        device.publish("t", "x")


def test_disconnect_is_safe_before_connect(mqtt_device):
    device = mqtt_device("feeder-001")
    device.disconnect()
    device.disconnect(abrupt=True)
    assert device.connected is False


def test_close_is_idempotent(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.close()
    device.close()
    assert device.connected is False
    assert mqtt_broker.messages() == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, b""),
        ("abc", b"abc"),
        (b"raw", b"raw"),
        (bytearray(b"ba"), b"ba"),
        ({"a": 1}, b'{"a":1}'),
        ([1, 2], b"[1,2]"),
        (12, b"12"),
        (True, b"true"),
    ],
)
def test_encode_payload(value, expected):
    assert encode_payload(value) == expected


def test_encode_payload_rejects_objects():
    with pytest.raises(TypeError, match="unsupported payload type"):
        encode_payload(object())


def test_connect_to_unused_port_raises_device_error():
    device = SimulatedDevice("nobody", "127.0.0.1", 1, connect_timeout=0.5)
    with pytest.raises(DeviceError, match="could not connect"):
        device.connect()
