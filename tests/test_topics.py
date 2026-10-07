import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import BaseModel

from typed_mqtt_bus import Topic


class Reading(BaseModel):
    value: float


SENSOR = Topic("sites/{site}/sensors/{sensor_id}/reading", Reading)
VALUE = st.text(
    alphabet=st.characters(codec="utf-8", exclude_characters="/+#\x00"),
    min_size=1,
    max_size=12,
)


def test_exposes_template_model_and_parameters() -> None:
    assert SENSOR.template == "sites/{site}/sensors/{sensor_id}/reading"
    assert SENSOR.model is Reading
    assert SENSOR.params == ("site", "sensor_id")


def test_builds_concrete_topic_name() -> None:
    assert SENSOR.name(site="lab", sensor_id="t1") == "sites/lab/sensors/t1/reading"


def test_name_requires_every_parameter() -> None:
    with pytest.raises(ValueError, match="missing parameter: sensor_id"):
        SENSOR.name(site="lab")


def test_filter_uses_single_level_wildcard_for_unbound_parameters() -> None:
    assert SENSOR.filter() == "sites/+/sensors/+/reading"
    assert SENSOR.filter(site="lab") == "sites/lab/sensors/+/reading"


@pytest.mark.parametrize("method", ["name", "filter"])
def test_rejects_unknown_parameters(method: str) -> None:
    with pytest.raises(ValueError, match="unknown parameter: room"):
        getattr(SENSOR, method)(site="lab", sensor_id="t1", room="b")


@pytest.mark.parametrize("value", ["", "a/b", "+", "lab#", "nul\x00"])
def test_rejects_values_that_would_change_topic_structure(value: str) -> None:
    with pytest.raises(ValueError, match="site"):
        SENSOR.name(site=value, sensor_id="t1")


def test_match_extracts_parameters() -> None:
    assert SENSOR.match("sites/lab/sensors/t1/reading") == {"site": "lab", "sensor_id": "t1"}


@pytest.mark.parametrize(
    "topic",
    [
        "sites/lab/sensors/t1/status",
        "sites/lab/sensors/t1",
        "sites/lab/sensors/t1/reading/extra",
        "zones/lab/sensors/t1/reading",
    ],
)
def test_match_rejects_other_topics(topic: str) -> None:
    assert SENSOR.match(topic) is None


def test_placeholder_does_not_match_system_topics() -> None:
    status = Topic("{source}/status", Reading)

    assert status.match("$SYS/status") is None
    assert status.match("broker/status") == {"source": "broker"}


def test_topic_without_parameters() -> None:
    heartbeat = Topic("system/heartbeat", Reading)

    assert heartbeat.params == ()
    assert heartbeat.name() == heartbeat.filter() == "system/heartbeat"
    assert heartbeat.match("system/heartbeat") == {}


@pytest.mark.parametrize(
    ("template", "reason"),
    [
        ("", "empty"),
        ("sites/+/reading", "wildcard"),
        ("sites/#", "wildcard"),
        ("sites/{site}/{site}", "duplicate"),
        ("sites/{1st}/reading", "placeholder"),
        ("sites/prefix-{site}/reading", "placeholder"),
    ],
)
def test_rejects_invalid_templates(template: str, reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        Topic(template, Reading)


def test_repr_shows_template_and_model() -> None:
    assert repr(SENSOR) == "Topic('sites/{site}/sensors/{sensor_id}/reading', Reading)"


@given(site=VALUE, sensor_id=VALUE)
def test_match_inverts_name(site: str, sensor_id: str) -> None:
    topic = SENSOR.name(site=site, sensor_id=sensor_id)

    assert SENSOR.match(topic) == {"site": site, "sensor_id": sensor_id}
