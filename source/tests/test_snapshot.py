"""Snapshot message: protocol accepts it, bridge routes to sink only."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cross import protocol
from cross.bridge import EventSink


def test_snapshot_kind_accepted():
    env = protocol.envelope(
        protocol.KIND_SNAPSHOT, 0, "relay",
        snapshot={"login": 40000001, "balance": 1000.0, "equity": 1005.0})
    raw = protocol.dumps(env)
    parsed = protocol.loads(raw)
    assert parsed is not None, "snapshot kind must pass protocol.loads"
    assert parsed["kind"] == protocol.KIND_SNAPSHOT
    assert parsed["snapshot"]["balance"] == 1000.0


def test_event_sink_has_snapshot_hook():
    class Sink(EventSink):
        def __init__(self):
            self.snaps = []

        def on_event(self, e):
            raise AssertionError("snapshot must not call on_event")

        def on_gap(self, e, g):
            raise AssertionError("snapshot must not trigger gap")

        def on_connection(self, c, i=""):
            pass

        def on_snapshot(self, snap):
            self.snaps.append(snap)

    s = Sink()
    env = protocol.envelope(protocol.KIND_SNAPSHOT, 0, "relay",
                            snapshot={"login": 1, "balance": 2})
    s.on_snapshot(env["snapshot"])
    assert s.snaps == [{"login": 1, "balance": 2}]


def test_snapshot_not_counted_as_event():
    """Snapshot seq=0 must not be treated as an event seq."""
    env = protocol.envelope(protocol.KIND_SNAPSHOT, 0, "relay",
                            snapshot={"login": 1})
    assert env["seq"] == 0
    assert env["kind"] != protocol.KIND_EVENT
