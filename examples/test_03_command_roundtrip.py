"""Example 3: app sends a command, device receives it and replies with an ack."""

from pytest_mqtt_sim import assert_published


def test_device_handles_feed_command(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.subscribe("devices/feeder-001/command")

    app = mqtt_device("app").connect()
    app.publish(
        "devices/feeder-001/command",
        {"action": "feed", "portion": 2},
        qos=1,
    )

    command = device.wait_for_message(
        "devices/feeder-001/command", {"action": "feed"}
    )
    assert command.json() == {"action": "feed", "portion": 2}

    device.publish(
        "devices/feeder-001/ack",
        {"command": "feed", "portion": command.json()["portion"], "ok": True},
        qos=1,
    )

    assert_published(
        mqtt_broker,
        "devices/feeder-001/ack",
        {"ok": True, "portion": 2},
    )
