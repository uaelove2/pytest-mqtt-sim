"""YAML scenario runner for simulated MQTT devices."""

from __future__ import annotations

import os
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Callable, Optional

import yaml

from .errors import ScenarioError

SUPPORTED_STEPS = (
    "connect",
    "delay",
    "disconnect",
    "duplicate",
    "heartbeat",
    "publish",
    "reconnect",
    "subscribe",
    "wait_message",
)


def load_scenario(source: Any) -> Any:
    """Load a scenario from a YAML file path, a mapping or a step list."""
    if isinstance(source, (str, os.PathLike)):
        path = Path(source)
        if not path.is_file():
            raise ScenarioError(f"scenario file not found: {path}")
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            raise ScenarioError(f"invalid YAML in {path}: {exc}") from exc
    else:
        data = source
    if not isinstance(data, (Mapping, list)):
        raise ScenarioError(
            "a scenario must be a mapping with a 'steps' list, a list of steps "
            f"or a path to a YAML file, got {type(data).__name__}"
        )
    if isinstance(data, Mapping):
        steps = data.get("steps")
        if not isinstance(steps, list) or not steps:
            raise ScenarioError("scenario must define a non-empty 'steps' list")
    else:
        if not data:
            raise ScenarioError("scenario must define at least one step")
    return data


def scenario_steps(source: Any) -> list:
    data = load_scenario(source)
    return data["steps"] if isinstance(data, Mapping) else data


def _parse_step(step: Any, index: int) -> tuple:
    if isinstance(step, str):
        name, argument = step.strip().lower(), None
    elif isinstance(step, Mapping) and len(step) == 1:
        name, argument = next(iter(step.items()))
        name = str(name).strip().lower()
    else:
        raise ScenarioError(
            f"step {index}: each step must be a string or a single-key mapping, "
            f"got {step!r}"
        )
    return name, argument


def _substitute(value: Any, context: dict) -> Any:
    if isinstance(value, str):
        for key, replacement in context.items():
            value = value.replace("{" + key + "}", str(replacement))
        return value
    if isinstance(value, list):
        return [_substitute(item, context) for item in value]
    if isinstance(value, Mapping):
        return {key: _substitute(item, context) for key, item in value.items()}
    return value


def _options(argument: Any, name: str, index: int) -> dict:
    if argument is None:
        return {}
    if isinstance(argument, Mapping):
        return dict(argument)
    raise ScenarioError(
        f"step {index} ({name}): expected a mapping of options, got {argument!r}"
    )


def _require_topic(options: dict, name: str, index: int) -> str:
    topic = options.get("topic")
    if not topic or not isinstance(topic, str):
        raise ScenarioError(f"step {index} ({name}): 'topic' is required")
    return topic


# -- step handlers ---------------------------------------------------------
def _step_connect(device, argument, context, index):
    device.connect()


def _step_disconnect(device, argument, context, index):
    if isinstance(argument, Mapping):
        abrupt = bool(argument.get("abrupt", True))
    elif isinstance(argument, str):
        abrupt = argument.strip().lower() in ("abrupt", "true", "yes", "1")
    else:
        abrupt = bool(argument)
    device.disconnect(abrupt=abrupt)


def _step_reconnect(device, argument, context, index):
    device.reconnect()


def _step_delay(device, argument, context, index):
    if isinstance(argument, Mapping):
        seconds = argument.get("seconds", argument.get("delay"))
    else:
        seconds = argument
    if seconds is None:
        raise ScenarioError(f"step {index} (delay): a number of seconds is required")
    time.sleep(float(seconds))


def _step_heartbeat(device, argument, context, index):
    options = _options(argument, "heartbeat", index)
    device.heartbeat(
        options.get("topic"),
        interval=float(options.get("interval", 0.5)),
        count=int(options.get("count", 3)),
        payload=options.get("payload"),
        qos=int(options.get("qos", 0)),
    )


def _step_publish(device, argument, context, index):
    options = _options(argument, "publish", index)
    topic = _require_topic(options, "publish", index)
    device.publish(
        topic,
        options.get("payload"),
        qos=int(options.get("qos", 1)),
        retain=bool(options.get("retain", False)),
        duplicate=bool(options.get("duplicate", False)),
        times=options.get("times"),
    )


def _step_duplicate(device, argument, context, index):
    options = _options(argument, "duplicate", index)
    topic = _require_topic(options, "duplicate", index)
    times = options.get("times", 2)
    device.publish(
        topic,
        options.get("payload"),
        qos=int(options.get("qos", 1)),
        retain=bool(options.get("retain", False)),
        duplicate=True,
        times=int(times),
    )


def _step_subscribe(device, argument, context, index):
    if isinstance(argument, str):
        device.subscribe(argument)
    else:
        options = _options(argument, "subscribe", index)
        topic = _require_topic(options, "subscribe", index)
        device.subscribe(topic, qos=int(options.get("qos", 1)))


def _step_wait_message(device, argument, context, index):
    options = _options(argument, "wait_message", index)
    device.wait_for_message(
        topic=options.get("topic"),
        payload=options.get("payload"),
        timeout=float(options.get("timeout", 3.0)),
    )


_STEP_HANDLERS: dict = {
    "connect": _step_connect,
    "delay": _step_delay,
    "disconnect": _step_disconnect,
    "duplicate": _step_duplicate,
    "heartbeat": _step_heartbeat,
    "publish": _step_publish,
    "reconnect": _step_reconnect,
    "subscribe": _step_subscribe,
    "wait_message": _step_wait_message,
}


def run_scenario(
    device,
    scenario: Any,
    *,
    on_step: Optional[Callable[[int, str], None]] = None,
):
    """Run every step of ``scenario`` against ``device``.

    ``scenario`` may be a YAML file path, a mapping with a ``steps`` key, or a
    plain list of steps. Strings in step options may contain ``{client_id}``
    which is replaced with ``device.client_id``.
    """
    steps = scenario_steps(scenario)
    context = {"client_id": device.client_id}
    for index, raw_step in enumerate(steps, 1):
        name, argument = _parse_step(raw_step, index)
        handler = _STEP_HANDLERS.get(name)
        if handler is None:
            raise ScenarioError(
                f"step {index}: unknown step {name!r}; supported steps are: "
                + ", ".join(SUPPORTED_STEPS)
            )
        argument = _substitute(argument, context)
        try:
            handler(device, argument, context, index)
        except ScenarioError:
            raise
        except Exception as exc:  # noqa: BLE001 - report the failing step
            raise ScenarioError(f"step {index} ({name}) failed: {exc}") from exc
        if on_step is not None:
            on_step(index, name)
    return device
