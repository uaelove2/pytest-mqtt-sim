import threading
import time

import pytest

from pytest_mqtt_sim import DeviceError, ScenarioError, load_scenario, run_scenario
from pytest_mqtt_sim.scenario import scenario_steps


def write_yaml(tmp_path, text, name="scenario.yaml"):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def wait_for_count(messages_callable, count, timeout=3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if len(messages_callable()) >= count:
            break
        time.sleep(0.02)
    return messages_callable()


def test_load_scenario_from_yaml_file(tmp_path):
    path = write_yaml(
        tmp_path,
        """
device:
  client_id: feeder-001
steps:
  - connect
  - publish:
      topic: devices/feeder-001/status
      payload: {online: true}
""",
    )
    data = load_scenario(path)
    assert data["device"] == {"client_id": "feeder-001"}
    assert data["steps"][0] == "connect"
    assert data["steps"][1]["publish"]["topic"] == "devices/feeder-001/status"


def test_load_scenario_accepts_step_list():
    steps = ["connect", {"publish": {"topic": "t", "payload": "x"}}]
    assert scenario_steps(steps) == steps


def test_load_scenario_missing_file_raises(tmp_path):
    with pytest.raises(ScenarioError, match="not found"):
        load_scenario(tmp_path / "missing.yaml")


def test_load_scenario_invalid_yaml_raises(tmp_path):
    path = write_yaml(tmp_path, "steps: [connect, publish\n")
    with pytest.raises(ScenarioError, match="invalid YAML"):
        load_scenario(path)


@pytest.mark.parametrize(
    "content",
    [
        "",
        "just a string",
        "device:\n  client_id: feeder-001\n",
        "steps: []\n",
        "steps: connect\n",
    ],
)
def test_load_scenario_rejects_malformed_content(tmp_path, content):
    path = write_yaml(tmp_path, content)
    with pytest.raises(ScenarioError):
        load_scenario(path)


def test_run_scenario_full_lifecycle(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001")
    steps = [
        "connect",
        {"subscribe": {"topic": "devices/{client_id}/command"}},
        {
            "publish": {
                "topic": "devices/{client_id}/status",
                "payload": {"state": "online", "battery": 87},
                "qos": 1,
            }
        },
        {
            "heartbeat": {
                "topic": "devices/{client_id}/heartbeat",
                "interval": 0.01,
                "count": 2,
            }
        },
        {
            "duplicate": {
                "topic": "devices/{client_id}/status",
                "payload": {"state": "online", "battery": 87},
                "times": 2,
            }
        },
        {"delay": 0.01},
        {"disconnect": "abrupt"},
        "reconnect",
        {"subscribe": "devices/{client_id}/command"},
    ]
    run_scenario(device, steps)

    assert device.connected is True
    status_messages = mqtt_broker.messages("devices/feeder-001/status")
    assert len(status_messages) == 3
    heartbeats = wait_for_count(
        lambda: mqtt_broker.messages("devices/feeder-001/heartbeat"), 2
    )
    assert len(heartbeats) == 2
    assert [m.json()["seq"] for m in heartbeats] == [1, 2]


def test_wait_message_after_subscribe(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001")

    def publish_later():
        time.sleep(0.15)
        app = mqtt_device("app").connect()
        app.publish("devices/feeder-001/command", {"action": "feed", "portion": 2})
        time.sleep(0.2)
        app.disconnect()

    worker = threading.Thread(target=publish_later, daemon=True)
    worker.start()
    run_scenario(
        device,
        [
            "connect",
            {"subscribe": "devices/{client_id}/command"},
            {
                "wait_message": {
                    "topic": "devices/{client_id}/command",
                    "payload": {"action": "feed"},
                    "timeout": 3,
                }
            },
        ],
    )
    worker.join(timeout=3)
    assert device.messages[-1].json() == {"action": "feed", "portion": 2}


def test_run_scenario_substitutes_client_id_in_topics(mqtt_device, mqtt_broker):
    device = mqtt_device("pump-007").connect()
    run_scenario(
        device,
        [
            {
                "publish": {
                    "topic": "devices/{client_id}/telemetry",
                    "payload": {"flow": 12},
                }
            }
        ],
    )
    message = mqtt_broker.wait_for_message("devices/pump-007/telemetry")
    assert message is not None
    assert message.json() == {"flow": 12}


def test_run_scenario_disconnect_defaults_to_graceful(mqtt_device):
    device = mqtt_device("feeder-001")
    run_scenario(device, ["connect", {"disconnect": None}])
    assert device.connected is False


def test_run_scenario_disconnect_abrupt_flag(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001")
    run_scenario(device, ["connect", {"disconnect": {"abrupt": True}}])
    assert device.connected is False
    deadline = time.time() + 2
    while "feeder-001" in mqtt_broker.client_ids() and time.time() < deadline:
        time.sleep(0.02)
    assert "feeder-001" not in mqtt_broker.client_ids()


def test_run_scenario_delay_sleeps(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    started = time.time()
    run_scenario(device, [{"delay": 0.1}])
    assert time.time() - started >= 0.08


def test_run_scenario_on_step_callback(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    seen = []
    run_scenario(
        device,
        [{"publish": {"topic": "t", "payload": 1}}, {"delay": 0.0}],
        on_step=lambda index, name: seen.append((index, name)),
    )
    assert seen == [(1, "publish"), (2, "delay")]


def test_unknown_step_reports_step_number(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(ScenarioError) as excinfo:
        run_scenario(device, ["connect", {"explode": {}}])
    message = str(excinfo.value)
    assert "step 2" in message
    assert "unknown step 'explode'" in message
    assert "supported steps" in message


@pytest.mark.parametrize(
    "step", [{"publish": {"topic": "t"}, "delay": 1}, 123, ["connect"]]
)
def test_invalid_step_shapes_raise(mqtt_device, step):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(ScenarioError, match="each step must be"):
        run_scenario(device, [step])


def test_failing_step_keeps_cause_and_step_number(mqtt_device):
    device = mqtt_device("feeder-001")
    with pytest.raises(ScenarioError) as excinfo:
        run_scenario(
            device,
            [
                "connect",
                {"wait_message": {"topic": "nothing", "timeout": 0.1}},
                "reconnect",
            ],
        )
    message = str(excinfo.value)
    assert "step 2 (wait_message) failed" in message
    assert isinstance(excinfo.value.__cause__, DeviceError)


def test_publish_requires_topic(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(ScenarioError, match="'topic' is required"):
        run_scenario(device, [{"publish": {"payload": 1}}])


def test_options_must_be_mapping(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(ScenarioError, match="expected a mapping"):
        run_scenario(device, [{"heartbeat": "fast"}])


def test_duplicate_step_defaults_to_two_messages(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    run_scenario(
        device,
        [{"duplicate": {"topic": "devices/feeder-001/report", "payload": {"n": 1}}}],
    )
    assert len(mqtt_broker.messages("devices/feeder-001/report")) == 2


def test_wait_message_timeout_is_reported_as_scenario_error(mqtt_device):
    device = mqtt_device("feeder-001").connect()
    with pytest.raises(ScenarioError, match=r"step 2 \(wait_message\) failed"):
        run_scenario(
            device,
            [
                {"subscribe": "devices/feeder-001/command"},
                {
                    "wait_message": {
                        "topic": "devices/feeder-001/command",
                        "timeout": 0.1,
                    }
                },
            ],
        )
