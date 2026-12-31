# Changelog

## 0.1.0 (2026-12-31)

Initial release.

- Built-in in-process MQTT 3.1.1 broker (QoS 0/1 publish, retained messages, `+` and `#`
  wildcards) that starts automatically for each pytest session.
- `mqtt_device` fixture and `SimulatedDevice` class with `connect`, graceful and abrupt
  `disconnect`, `reconnect`, `publish` (including duplicate reports), `heartbeat`,
  `subscribe`, `unsubscribe` and `wait_for_message`.
- `mqtt_broker`, `run_scenario` and `mqtt_scenario` fixtures, plus the `--mqtt-broker`
  option to run against an existing broker.
- YAML scenario runner with `connect`, `disconnect`, `reconnect`, `publish`, `duplicate`,
  `heartbeat`, `subscribe`, `wait_message` and `delay` steps and `{client_id}` templates.
- `assert_published` / `assert_not_published` helpers with failure output that lists the
  messages observed by the broker.
- 102 tests, three runnable examples and a CI workflow for Python 3.10–3.13.
