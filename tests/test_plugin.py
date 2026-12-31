import pytest

from pytest_mqtt_sim import MQTTBroker

pytest_plugins = ["pytester"]


def run(pytester, *args):
    return pytester.runpytest("-q", "-p", "no:cacheprovider", *args)


def test_fixtures_are_available_and_flow_works(pytester):
    pytester.makepyfile(
        """
        from pytest_mqtt_sim import assert_published

        def test_device_flow(mqtt_device, mqtt_broker):
            device = mqtt_device("feeder-001").connect()
            device.publish("devices/feeder-001/status", {"online": True}, qos=1)
            assert_published(mqtt_broker, "devices/feeder-001/status", {"online": True})
        """
    )
    result = run(pytester)
    result.assert_outcomes(passed=1)


def test_generated_client_ids_are_unique(pytester):
    pytester.makepyfile(
        """
        def test_ids(mqtt_device):
            first = mqtt_device()
            second = mqtt_device()
            assert first.client_id != second.client_id
            assert first.client_id.startswith("sim-device-")
        """
    )
    result = run(pytester)
    result.assert_outcomes(passed=1)


def test_run_scenario_fixture_reads_yaml(pytester):
    pytester.makefile(
        ".yaml",
        scenario="""
steps:
  - connect
  - publish:
      topic: devices/sensor-1/reading
      payload: {temperature: 21.5}
      qos: 1
""",
    )
    pytester.makepyfile(
        """
        from pytest_mqtt_sim import assert_published

        def test_scenario(run_scenario, mqtt_device, mqtt_broker):
            device = mqtt_device("sensor-1")
            run_scenario(device, "scenario.yaml")
            assert device.connected
            assert_published(mqtt_broker, "devices/sensor-1/reading", {"temperature": 21.5})
        """
    )
    result = run(pytester)
    result.assert_outcomes(passed=1)


def test_mqtt_scenario_fixture_reads_device_section(pytester):
    pytester.makefile(
        ".yaml",
        feeder="""
device:
  client_id: feeder-001
steps:
  - connect
  - subscribe: devices/{client_id}/command
  - publish:
      topic: devices/{client_id}/status
      payload: {state: online, battery: 87}
      qos: 1
  - heartbeat:
      interval: 0.01
      count: 2
  - duplicate:
      topic: devices/{client_id}/status
      payload: {state: online, battery: 87}
      times: 2
  - disconnect: abrupt
  - reconnect
""",
    )
    pytester.makepyfile(
        """
        from pytest_mqtt_sim import assert_published

        def test_feeder_scenario(mqtt_scenario, mqtt_broker):
            device = mqtt_scenario("feeder.yaml")
            assert device.client_id == "feeder-001"
            assert device.connected
            assert_published(
                mqtt_broker, "devices/feeder-001/status", {"battery": 87}, count=3
            )
            assert_published(mqtt_broker, "devices/feeder-001/heartbeat", count=2)
        """
    )
    result = run(pytester)
    result.assert_outcomes(passed=1)


def test_mqtt_scenario_rejects_unknown_device_option(pytester):
    pytester.makefile(
        ".yaml",
        broken="""
device:
  client_id: feeder-001
  port: 1883
steps:
  - connect
""",
    )
    pytester.makepyfile(
        """
        def test_broken(mqtt_scenario):
            mqtt_scenario("broken.yaml")
        """
    )
    result = run(pytester)
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*unknown device option*port*"])


def test_assert_published_failure_lists_observed_messages(pytester):
    pytester.makepyfile(
        """
        from pytest_mqtt_sim import assert_published

        def test_missing_message(mqtt_device, mqtt_broker):
            device = mqtt_device("feeder-001").connect()
            device.publish("devices/feeder-001/status", {"state": "online"}, qos=1)
            assert_published(mqtt_broker, "devices/feeder-001/alarm", timeout=0.1)
        """
    )
    result = run(pytester)
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*expected a message on 'devices/feeder-001/alarm'*",
            "*devices/feeder-001/status -> *",
        ]
    )


def test_assert_published_count_mismatch(pytester):
    pytester.makepyfile(
        """
        from pytest_mqtt_sim import assert_published

        def test_count(mqtt_device, mqtt_broker):
            device = mqtt_device("feeder-001").connect()
            device.publish("reports", {"n": 1}, duplicate=True, times=2)
            assert_published(mqtt_broker, "reports", count=1)
        """
    )
    result = run(pytester)
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*expected exactly 1 message(s) on 'reports'*found 2*"])


def test_assert_not_published_passes_and_fails(pytester):
    pytester.makepyfile(
        test_ok="""
        from pytest_mqtt_sim import assert_not_published

        def test_nothing(mqtt_device, mqtt_broker):
            device = mqtt_device("feeder-001").connect()
            device.publish("devices/feeder-001/status", {"state": "online"}, qos=1)
            assert_not_published(mqtt_broker, "devices/feeder-001/alarm", timeout=0.05)
        """,
        test_bad="""
        from pytest_mqtt_sim import assert_not_published

        def test_unexpected(mqtt_device, mqtt_broker):
            device = mqtt_device("feeder-001").connect()
            device.publish("devices/feeder-001/alarm", {"code": "low_food"}, qos=1)
            assert_not_published(mqtt_broker, "devices/feeder-001/alarm", timeout=0.2)
        """,
    )
    result = run(pytester, "test_ok.py")
    result.assert_outcomes(passed=1)
    result = run(pytester, "test_bad.py")
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*expected no message on 'devices/feeder-001/alarm'*"])


def test_external_broker_option(pytester):
    broker = MQTTBroker().start()
    try:
        pytester.makepyfile(
            """
            from pytest_mqtt_sim import assert_published

            def test_against_external_broker(mqtt_device, mqtt_broker):
                assert mqtt_broker.external is True
                device = mqtt_device("feeder-001").connect()
                device.publish("devices/feeder-001/status", {"online": True}, qos=1)
                assert_published(
                    mqtt_broker, "devices/feeder-001/status", {"online": True}
                )
            """
        )
        result = run(pytester, "--mqtt-broker", f"127.0.0.1:{broker.port}")
        result.assert_outcomes(passed=1)
    finally:
        broker.stop()


def test_invalid_broker_option_is_a_usage_error(pytester):
    pytester.makepyfile("def test_x():\n    pass\n")
    result = pytester.runpytest("-q", "--mqtt-broker", "localhost")
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*--mqtt-broker must look like HOST:PORT*"])
    assert "INTERNALERROR" not in result.stdout.str() + result.stderr.str()


def test_help_lists_option(pytester):
    result = pytester.runpytest("--help")
    assert "--mqtt-broker" in result.stdout.str()
