import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "data_generator"))
import generate_sms_data as g  # noqa: E402


def _read(path):
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines()]


def test_segments_rules():
    assert g.sms_segments("a" * 160) == 1
    assert g.sms_segments("a" * 161) == 2
    assert g.sms_segments("a" * 307) == 3
    assert g.sms_segments("नमस्ते" + "a" * 64) == 1  # 70 chars UCS-2
    assert g.sms_segments("नमस्ते" + "a" * 65) == 2
    assert g.sms_segments("") == 1


def test_layout_and_determinism(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    s1 = g.generate_range(a, date(2026, 1, 5), days=2, messages_per_day=300)
    s2 = g.generate_range(b, date(2026, 1, 5), days=2, messages_per_day=300)
    assert s1["messages"] == s2["messages"] > 0
    for entity in ("accounts", "campaigns", "sms_messages", "delivery_events"):
        assert len(list((a / entity).glob("dt=*/*"))) == 2
    f = "sms_messages/dt=2026-01-05/messages.jsonl"
    assert (a / f).read_bytes() == (b / f).read_bytes()


def test_referential_integrity_and_lifecycle(tmp_path):
    g.generate_range(tmp_path, date(2026, 1, 7), days=1, messages_per_day=500)
    msgs = _read(tmp_path / "sms_messages/dt=2026-01-07/messages.jsonl")
    events = _read(tmp_path / "delivery_events/dt=2026-01-07/events.jsonl")
    ids = {m["message_id"] for m in msgs}
    assert {e["message_id"] for e in events} <= ids
    types = {e["event_type"] for e in events}
    assert {"queued", "sent", "delivered"} <= types
    assert all(m["segments"] == g.sms_segments(m["body"]) for m in msgs)
