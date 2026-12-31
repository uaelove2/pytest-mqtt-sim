# pytest-mqtt-sim

[![CI](https://github.com/uaelove2/pytest-mqtt-sim/actions/workflows/ci.yml/badge.svg)](https://github.com/uaelove2/pytest-mqtt-sim/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.9%20%7C%203.10%20%7C%203.11%20%7C%203.12%20%7C%203.13-blue)
![License](https://img.shields.io/badge/license-MIT-green)

Simulate MQTT devices in pytest — no hardware, no external broker, no sleep-filled tests.

IoT integration tests usually depend on a physical device: turning it off, dropping the
network or making it report twice is either impossible or painfully slow. `pytest-mqtt-sim`
turns those scenarios into ordinary pytest tests:

- a **built-in in-process MQTT broker** starts automatically, so nothing has to be installed or left running;
- a **`mqtt_device` fixture** gives you a simulated device with `connect / disconnect(abrupt) / reconnect / publish / heartbeat / subscribe / wait_for_message`;
- **YAML scenarios** describe a whole device lifecycle (`online`, `heartbeat`, `duplicate`, `abrupt disconnect`, `reconnect`) that you can reuse across tests;
- **assertions** (`assert_published`, `assert_not_published`) wait for messages and print every observed topic/payload when they fail.

中文说明见 [README.zh-CN.md](README.zh-CN.md)。

## Installation

```bash
pip install pytest-mqtt-sim
```

The plugin is registered automatically through the `pytest11` entry point. It requires
Python 3.9+ and installs `pytest`, `paho-mqtt` and `PyYAML`.

## Quickstart

```python
# tests/test_feeder.py
from pytest_mqtt_sim import assert_published


def test_feeder_reports_status(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()

    device.publish("devices/feeder-001/status", {"state": "online", "battery": 87}, qos=1)

    assert_published(mqtt_broker, "devices/feeder-001/status", {"state": "online"})
```

```text
tests/test_feeder.py .                                                   [100%]
```

Run it with `pytest`. The broker and all devices are cleaned up automatically.

### Simulating flaky hardware

```python
def test_device_survives_abrupt_disconnect(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.publish("devices/feeder-001/status", {"state": "online"})

    device.disconnect(abrupt=True)   # TCP socket closed without DISCONNECT
    device.reconnect()

    device.publish("devices/feeder-001/status", {"state": "reconnected"})
    assert_published(mqtt_broker, "devices/feeder-001/status", {"state": "reconnected"})
```

```python
def test_duplicate_report_is_detected(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()

    # send the same payload twice, as a device retransmitting after a timeout
    device.publish("devices/feeder-001/report", {"portion": 2}, duplicate=True)

    assert_published(mqtt_broker, "devices/feeder-001/report", count=2)
```

## YAML scenarios

Describe the device once and replay it from several tests:

```yaml
# scenarios/online_offline.yaml
device:
  client_id: feeder-002
steps:
  - connect
  - subscribe: devices/{client_id}/command
  - publish:
      topic: devices/{client_id}/status
      payload: {state: online, battery: 87}
      qos: 1
  - duplicate:
      topic: devices/{client_id}/status
      payload: {state: online, battery: 87}
      times: 2
  - heartbeat:
      interval: 0.05
      count: 2
  - disconnect: abrupt
  - delay: 0.05
  - reconnect
  - publish:
      topic: devices/{client_id}/status
      payload: {state: reconnected, battery: 86}
```

```python
def test_online_offline(mqtt_scenario, mqtt_broker):
    device = mqtt_scenario("scenarios/online_offline.yaml")

    assert device.connected
    assert_published(mqtt_broker, "devices/feeder-002/status", {"state": "online"}, count=3)
    assert_published(mqtt_broker, "devices/feeder-002/status", {"state": "reconnected"})
```

`{client_id}` in any string option is replaced with the device's client id, so the same
scenario can be reused with a different `device.client_id`.

Relative scenario paths are looked up next to the test file first, then in the current
working directory.

### Supported steps

| Step | Example | What it does |
| --- | --- | --- |
| `connect` | `- connect` | Connect and wait for CONNACK |
| `disconnect` | `- disconnect: abrupt` / `- disconnect` | Close the socket (abrupt) or send DISCONNECT (graceful); `{abrupt: true}` also works |
| `reconnect` | `- reconnect` | Disconnect if needed, then connect again |
| `publish` | `- publish: {topic: t, payload: {a: 1}, qos: 1, retain: false}` | Publish a JSON / string / raw payload |
| `duplicate` | `- duplicate: {topic: t, payload: {a: 1}, times: 2}` | Publish the same payload `times` times |
| `heartbeat` | `- heartbeat: {topic: t, interval: 0.5, count: 3}` | Publish heartbeat messages with `seq` and `ts` |
| `subscribe` | `- subscribe: t` or `- subscribe: {topic: t, qos: 1}` | Subscribe and wait for SUBACK |
| `wait_message` | `- wait_message: {topic: t, payload: {a: 1}, timeout: 3}` | Wait for a message from the broker |
| `delay` | `- delay: 0.2` | Sleep for the given number of seconds |

A step is either a bare string (`connect`) or a single-key mapping. Unknown steps, missing
`topic` values and failed steps raise `ScenarioError` with the step number:

```text
ScenarioError: step 7 (disconnect) failed: device 'feeder-002' is not connected; call connect() first
```

## Fixtures and options

| Fixture | Scope | Description |
| --- | --- | --- |
| `mqtt_broker` | session | Handle to a running broker. Recorded messages are in `.published` / `.messages(topic=...)`; also `.wait_for_message(...)`, `.client_ids()`, `.disconnect_client(client_id)`, `.clear()`. |
| `mqtt_device` | function | Factory: `mqtt_device(client_id=None, *, keepalive=30, connect_timeout=5.0, heartbeat_topic=None)`. Devices are closed after the test. |
| `run_scenario` | function | `run_scenario(device, scenario)` where `scenario` is a path, a mapping with `steps`, or a list of steps. |
| `mqtt_scenario` | function | `mqtt_scenario(scenario)` builds the device from the `device` section and runs all steps; returns the device. |

Command line option:

```text
--mqtt-broker HOST:PORT   Use an existing MQTT broker instead of the built-in in-process one.
```

By default each pytest session starts its own broker on `127.0.0.1` with a free port, so
tests need no external service. With `--mqtt-broker` the plugin connects a passive
subscriber (`#`) to the given broker to record messages for `assert_published`.
`disconnect_client()` is only available on the built-in broker; simulated devices
(`abrupt disconnect`, `duplicate`, `heartbeat`) work with either mode.

## Assertions

```python
from pytest_mqtt_sim import assert_not_published, assert_published

assert_published(broker, topic, payload=None, *, timeout=2.0, count=None)
assert_not_published(broker, topic, payload=None, *, timeout=0.3)
```

- `topic` is an MQTT filter: wildcards `+` and `#` work.
- `payload=None` matches any payload. Strings and bytes are compared literally (a JSON
  string is also compared after parsing); dicts are matched as a **subset** of the JSON
  object, so `{"state": "online"}` matches `{"state": "online", "battery": 87}`.
- `count` requires exactly that many matching messages.
- Failures list the last observed messages, for example:

```text
AssertionError: expected a message on 'devices/feeder-001/alarm' (payload=None) within 2.0s; observed messages:
  devices/feeder-001/status -> '{"state":"online"}' (client=feeder-001)
```

## Python API

Everything the fixtures use is importable directly, which is handy in `conftest.py`,
scripts or when you need an external broker in tests:

```python
from pytest_mqtt_sim import MQTTBroker, SimulatedDevice, assert_published

with MQTTBroker() as broker:                 # starts and stops automatically
    device = SimulatedDevice("feeder-001", broker.host, broker.port).connect()
    device.publish("devices/feeder-001/status", {"state": "online"})
    assert_published(broker, "devices/feeder-001/status", {"state": "online"})
    device.close()
```

`SimulatedDevice` methods:

| Method | Description |
| --- | --- |
| `connect(timeout=None)` | Connect and wait for CONNACK; calling it twice is a no-op |
| `disconnect(abrupt=False)` | Graceful DISCONNECT or abrupt socket close |
| `reconnect()` | Disconnect if needed and connect again |
| `publish(topic, payload=None, *, qos=1, retain=False, duplicate=False, times=None)` | Publish dict/list/str/bytes/numbers; `duplicate=True` sends it twice by default |
| `heartbeat(topic=None, *, interval=0.5, count=3, payload=None, qos=0)` | Publish `count` heartbeats |
| `start_heartbeat(topic=None, *, interval=0.5, payload=None)` / `stop_heartbeat()` | Background heartbeats |
| `subscribe(topic, qos=1)` / `unsubscribe(topic)` | Subscribe / unsubscribe and wait for the acknowledgement |
| `wait_for_message(topic=None, payload=None, timeout=3.0)` | Wait for a matching message (raises `DeviceError` on timeout) |
| `close()` | Stop heartbeats and disconnect |

## Built-in broker: scope and limitations

The bundled broker implements the MQTT 3.1.1 subset a device simulator needs:

- CONNECT/CONNACK, SUBSCRIBE/SUBACK, UNSUBSCRIBE/UNSUBACK, PINGREQ/PINGRESP, DISCONNECT;
- PUBLISH with QoS 0 and 1 (QoS 1 is acknowledged with PUBACK) and retained messages;
- `+` and `#` topic wildcards; messages are delivered to subscribers with QoS 0.

It has **no** TLS, authentication, will messages, QoS 2, sessions or persistence, and it is
not hardened for untrusted networks. It listens on `127.0.0.1` only and exists to make
tests deterministic, not to replace Mosquitto or EMQX in production.

## Examples

Three runnable examples live in [`examples/`](examples):

```bash
pytest examples
```

1. `test_01_publish_status.py` — publish status reports and duplicate reports.
2. `test_02_scenario_yaml.py` + `scenarios/online_offline.yaml` — YAML lifecycle scenario.
3. `test_03_command_roundtrip.py` — app sends a command, device replies with an ack.

## Development

```bash
python -m venv .venv
.venv/Scripts/activate        # Windows; use source .venv/bin/activate on Linux/macOS
pip install -e ".[test]"
pytest tests
pytest examples
```

The test suite has 102 tests covering the broker, the simulated device, the scenario
runner and the pytest plugin (including `pytester` tests for fixtures and CLI options).
CI runs tests and examples on Python 3.10–3.13 under Linux and Windows.

## License

MIT © 2026 Zuhang Lai
