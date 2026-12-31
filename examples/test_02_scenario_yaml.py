"""Example 2: drive the device from a YAML scenario file."""

from pytest_mqtt_sim import assert_published


def test_online_offline_scenario(mqtt_scenario, mqtt_broker):
    device = mqtt_scenario("scenarios/online_offline.yaml")

    assert device.connected
    # the online status was reported once and then duplicated
    assert_published(
        mqtt_broker, "devices/feeder-002/status", {"state": "online"}, count=3
    )
    assert_published(
        mqtt_broker, "devices/feeder-002/status", {"state": "reconnected"}, count=1
    )
    assert_published(mqtt_broker, "devices/feeder-002/heartbeat", count=2)
