from __future__ import annotations

SINGLE_LEVEL = "+"
MULTI_LEVEL = "#"


def validate_filter(topic_filter: str) -> None:
    if not topic_filter or "\x00" in topic_filter:
        raise ValueError(f"invalid topic filter: {topic_filter!r}")
    levels = topic_filter.split("/")
    for index, level in enumerate(levels):
        if MULTI_LEVEL in level and (level != MULTI_LEVEL or index != len(levels) - 1):
            raise ValueError(f"'#' must be the last level of the filter: {topic_filter!r}")
        if SINGLE_LEVEL in level and level != SINGLE_LEVEL:
            raise ValueError(f"'+' must occupy a whole level of the filter: {topic_filter!r}")


def validate_topic_name(topic: str) -> None:
    if not topic or any(char in topic for char in (SINGLE_LEVEL, MULTI_LEVEL, "\x00")):
        raise ValueError(f"invalid topic name: {topic!r}")


def topic_matches(topic_filter: str, topic: str) -> bool:
    validate_filter(topic_filter)
    validate_topic_name(topic)
    filter_levels = topic_filter.split("/")
    topic_levels = topic.split("/")
    if topic.startswith("$") and filter_levels[0] in (SINGLE_LEVEL, MULTI_LEVEL):
        return False
    for index, level in enumerate(filter_levels):
        if level == MULTI_LEVEL:
            return True
        if index >= len(topic_levels):
            return False
        if level != SINGLE_LEVEL and level != topic_levels[index]:
            return False
    return len(filter_levels) == len(topic_levels)
