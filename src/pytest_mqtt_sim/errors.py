"""Exceptions raised by pytest-mqtt-sim."""

from __future__ import annotations


class DeviceError(RuntimeError):
    """Raised when a simulated device cannot connect, publish or receive."""


class ScenarioError(AssertionError):
    """Raised when a YAML scenario is malformed or a step fails."""
