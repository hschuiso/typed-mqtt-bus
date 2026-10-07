from __future__ import annotations

from typing import Protocol, TypeVar

from pydantic import BaseModel

M = TypeVar("M", bound=BaseModel)


class Codec(Protocol):
    def encode(self, message: BaseModel) -> bytes: ...

    def decode(self, payload: bytes, model: type[M]) -> M: ...


class JsonCodec:
    def encode(self, message: BaseModel) -> bytes:
        return message.model_dump_json().encode()

    def decode(self, payload: bytes, model: type[M]) -> M:
        return model.model_validate_json(payload)
