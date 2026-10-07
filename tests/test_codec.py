import pytest
from pydantic import BaseModel, ValidationError

from typed_mqtt_bus import JsonCodec, RawMessage


class Alarm(BaseModel):
    zone: str
    level: int


def test_json_codec_round_trips_models() -> None:
    codec = JsonCodec()

    payload = codec.encode(Alarm(zone="north", level=3))

    assert payload == b'{"zone":"north","level":3}'
    assert codec.decode(payload, Alarm) == Alarm(zone="north", level=3)


def test_json_codec_rejects_payload_that_does_not_fit_model() -> None:
    with pytest.raises(ValidationError):
        JsonCodec().decode(b'{"zone":"north"}', Alarm)


@pytest.mark.parametrize("qos", [-1, 3])
def test_raw_message_rejects_invalid_qos(qos: int) -> None:
    with pytest.raises(ValueError, match="qos"):
        RawMessage(topic="a", payload=b"", qos=qos)
