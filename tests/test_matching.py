import pytest
from hypothesis import given
from hypothesis import strategies as st

from typed_mqtt_bus import topic_matches

LEVEL = st.text(
    alphabet=st.characters(codec="utf-8", exclude_characters="/+#\x00"),
    max_size=8,
)
TOPIC = st.lists(LEVEL, min_size=1, max_size=6).map("/".join).filter(bool)


@pytest.mark.parametrize(
    ("topic_filter", "topic", "expected"),
    [
        ("sport/tennis/player1", "sport/tennis/player1", True),
        ("sport/tennis/player1", "sport/tennis/player2", False),
        ("sport/tennis/+", "sport/tennis/player1", True),
        ("sport/tennis/+", "sport/tennis/player1/ranking", False),
        ("sport/+", "sport", False),
        ("sport/+", "sport/", True),
        ("+/+", "/finance", True),
        ("/+", "/finance", True),
        ("+", "/finance", False),
        ("sport/#", "sport", True),
        ("sport/#", "sport/tennis/player1/ranking", True),
        ("sport/tennis/#", "sport/football", False),
        ("#", "anything/at/all", True),
        ("#", "$SYS/broker/uptime", False),
        ("+/broker/uptime", "$SYS/broker/uptime", False),
        ("$SYS/#", "$SYS/broker/uptime", True),
        ("$SYS/+/uptime", "$SYS/broker/uptime", True),
    ],
)
def test_follows_mqtt_wildcard_rules(topic_filter: str, topic: str, expected: bool) -> None:
    assert topic_matches(topic_filter, topic) is expected


@pytest.mark.parametrize(
    "topic_filter", ["", "sport/#/ranking", "sport/ten#", "sport/ten+", "a\x00"]
)
def test_rejects_invalid_filters(topic_filter: str) -> None:
    with pytest.raises(ValueError, match="filter"):
        topic_matches(topic_filter, "sport")


@pytest.mark.parametrize("topic", ["", "sport/+", "sport/#", "a\x00"])
def test_rejects_invalid_topic_names(topic: str) -> None:
    with pytest.raises(ValueError, match="topic name"):
        topic_matches("#", topic)


@given(TOPIC)
def test_topic_matches_itself_as_filter(topic: str) -> None:
    assert topic_matches(topic, topic)


@given(TOPIC, st.data())
def test_replacing_any_level_with_plus_still_matches(topic: str, data: st.DataObject) -> None:
    levels = topic.split("/")
    index = data.draw(st.integers(min_value=0, max_value=len(levels) - 1))
    if index == 0 and topic.startswith("$"):
        return
    levels[index] = "+"

    assert topic_matches("/".join(levels), topic)


@given(TOPIC, st.data())
def test_hash_matches_every_suffix(topic: str, data: st.DataObject) -> None:
    levels = topic.split("/")
    keep = data.draw(st.integers(min_value=1, max_value=len(levels)))

    assert topic_matches("/".join([*levels[:keep], "#"]), topic)
