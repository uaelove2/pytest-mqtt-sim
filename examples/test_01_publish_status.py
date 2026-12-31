"""Example 1: a device reports its status and the test asserts it."""

from pytest_mqtt_sim import assert_published


def test_feeder_reports_status(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()

    device.publish(
        "devices/feeder-001/status",
        {"state": "online", "battery": 87},
        qos=1,
    )

    assert_published(
        mqtt_broker,
        "devices/feeder-001/status",
        {"state": "online"},
    )


def test_feeder_retries_duplicate_report(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-002").connect()

    device.publish(
        "devices/feeder-002/report",
        {"portion": 2, "result": "ok"},
        duplicate=True,
    )

    assert_published(mqtt_broker, "devices/feeder-002/report", count=2)
