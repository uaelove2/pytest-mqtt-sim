import pytest


@pytest.fixture(autouse=True)
def _clean_broker(mqtt_broker):
    """Every test starts and ends with an empty message log."""
    mqtt_broker.clear()
    yield
    mqtt_broker.clear()
