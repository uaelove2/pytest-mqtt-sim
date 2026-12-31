"""Assertion helpers for messages observed on a broker."""

from __future__ import annotations

import time
from typing import Any, Optional

from .broker import payload_matches, topic_matches


def matching_messages(broker, topic: str, payload: Any = None) -> list:
    """Return every message observed by ``broker`` matching topic and payload."""
    return [
        message
        for message in broker.published
        if topic_matches(topic, message.topic)
        and payload_matches(message.payload, payload)
    ]


def describe_messages(broker, limit: int = 10) -> str:
    messages = list(broker.published)[-limit:]
    if not messages:
        return "  (the broker has not observed any message)"
    lines = []
    for message in messages:
        lines.append(f"  {message.topic} -> {message.text!r} (client={message.client_id})")
    return "\n".join(lines)


def assert_published(
    broker,
    topic: str,
    payload: Any = None,
    *,
    timeout: float = 2.0,
    count: Optional[int] = None,
) -> list:
    """Wait until ``broker`` has seen a message matching ``topic``/``payload``.

    Args:
        broker: The ``mqtt_broker`` fixture (or any object with ``published``).
        topic: MQTT topic filter, wildcards ``+`` and ``#`` are supported.
        payload: Expected payload; strings are compared literally, dicts as a
            subset of the JSON object, ``None`` matches any payload.
        timeout: Seconds to wait for the message(s).
        count: Require exactly ``count`` matching messages.

    Returns the list of matching messages.
    """
    deadline = time.time() + timeout
    matches: list = []
    while True:
        matches = matching_messages(broker, topic, payload)
        if count is None:
            if matches:
                return matches
        elif len(matches) >= count:
            # Give a short moment for extra messages to settle, then require
            # the exact count.
            time.sleep(0.05)
            matches = matching_messages(broker, topic, payload)
            if len(matches) == count:
                return matches
            if len(matches) > count:
                raise AssertionError(
                    f"expected exactly {count} message(s) on {topic!r} "
                    f"(payload={payload!r}) but found {len(matches)}; "
                    f"observed messages:\n{describe_messages(broker)}"
                )
        if time.time() >= deadline:
            break
        time.sleep(0.02)
    if count is not None:
        raise AssertionError(
            f"expected exactly {count} message(s) on {topic!r} "
            f"(payload={payload!r}) within {timeout}s but found "
            f"{len(matches)}; observed messages:\n{describe_messages(broker)}"
        )
    raise AssertionError(
        f"expected a message on {topic!r} (payload={payload!r}) within "
        f"{timeout}s; observed messages:\n{describe_messages(broker)}"
    )


def assert_not_published(
    broker,
    topic: str,
    payload: Any = None,
    *,
    timeout: float = 0.3,
) -> None:
    """Fail if a matching message shows up within ``timeout`` seconds."""
    deadline = time.time() + timeout
    while True:
        matches = matching_messages(broker, topic, payload)
        if matches:
            raise AssertionError(
                f"expected no message on {topic!r} (payload={payload!r}) but "
                f"found {len(matches)}; observed messages:\n"
                f"{describe_messages(broker)}"
            )
        if time.time() >= deadline:
            return
        time.sleep(0.02)
