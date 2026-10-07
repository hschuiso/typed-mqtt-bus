from __future__ import annotations

import re
from typing import Generic, TypeVar

from pydantic import BaseModel

from .matching import MULTI_LEVEL, SINGLE_LEVEL

M = TypeVar("M", bound=BaseModel)

_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
_RESERVED = (SINGLE_LEVEL, MULTI_LEVEL, "/", "\x00")


class _Param:
    __slots__ = ("name",)

    def __init__(self, name: str) -> None:
        self.name = name


class Topic(Generic[M]):
    __slots__ = ("_levels", "model", "params", "template")

    def __init__(self, template: str, model: type[M]) -> None:
        self.template = template
        self.model = model
        self._levels = _parse(template)
        self.params = tuple(level.name for level in self._levels if isinstance(level, _Param))

    def name(self, **params: str) -> str:
        self._check_known(params)
        for param in self.params:
            if param not in params:
                raise ValueError(f"missing parameter: {param}")
        return self.filter(**params)

    def filter(self, **params: str) -> str:
        self._check_known(params)
        for key, value in params.items():
            _check_value(key, value)
        return "/".join(
            params.get(level.name, SINGLE_LEVEL) if isinstance(level, _Param) else level
            for level in self._levels
        )

    def match(self, topic: str) -> dict[str, str] | None:
        parts = topic.split("/")
        if len(parts) != len(self._levels):
            return None
        if topic.startswith("$") and isinstance(self._levels[0], _Param):
            return None
        params: dict[str, str] = {}
        for level, part in zip(self._levels, parts, strict=True):
            if isinstance(level, _Param):
                params[level.name] = part
            elif level != part:
                return None
        return params

    def _check_known(self, params: dict[str, str]) -> None:
        for key in params:
            if key not in self.params:
                raise ValueError(f"unknown parameter: {key}")

    def __repr__(self) -> str:
        return f"Topic({self.template!r}, {self.model.__name__})"


def _parse(template: str) -> tuple[str | _Param, ...]:
    if not template:
        raise ValueError("topic template must not be empty")
    levels: list[str | _Param] = []
    seen: set[str] = set()
    for level in template.split("/"):
        placeholder = _PLACEHOLDER.fullmatch(level)
        if placeholder is not None:
            name = placeholder.group(1)
            if name in seen:
                raise ValueError(f"duplicate parameter in template: {name}")
            seen.add(name)
            levels.append(_Param(name))
        elif SINGLE_LEVEL in level or MULTI_LEVEL in level:
            raise ValueError(f"templates use placeholders instead of wildcards: {template!r}")
        elif "{" in level or "}" in level:
            raise ValueError(f"placeholder must fill a whole level: {level!r}")
        else:
            levels.append(level)
    return tuple(levels)


def _check_value(name: str, value: str) -> None:
    if not value or any(char in value for char in _RESERVED):
        raise ValueError(f"invalid value for {name}: {value!r}")
