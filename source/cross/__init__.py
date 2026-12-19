"""XCAT-Cross 快车道链路层."""
from .protocol import (
    PROTOCOL_VERSION,
    EV_OPEN, EV_CLOSE, EV_MODIFY,
    envelope, loads, dumps, validate_event, to_v18_event,
    make_event_key,
)

__all__ = [
    "PROTOCOL_VERSION", "EV_OPEN", "EV_CLOSE", "EV_MODIFY",
    "envelope", "loads", "dumps", "validate_event", "to_v18_event",
    "make_event_key",
]
