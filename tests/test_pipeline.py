"""Plain-assert tests for the pipeline. Run with: python tests/test_pipeline.py"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "02_stream_etl"))
sys.path.insert(0, str(ROOT / "03_streaming_windows"))
sys.path.insert(0, str(ROOT / "05_anomaly_detection"))

import etl          # noqa: E402
import windows      # noqa: E402
import anomalies    # noqa: E402

SPACES = {"A-01": "A", "A-02": "A", "B-01": "B"}
START = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
END = START + timedelta(days=1)


def test_validation_accepts_a_good_event():
    good = {"event_id": "e1", "event_type": "space_transition", "ts": "2026-12-01T10:00:00Z",
            "space_id": "A-01", "section": "A", "state": "occupied"}
    assert etl.validate(good, SPACES, START, END) is None


def test_validation_rejects_each_fault():
    base = {"event_id": "e1", "event_type": "space_transition", "ts": "2026-12-01T10:00:00Z",
            "space_id": "A-01", "section": "A", "state": "occupied"}
    cases = [
        ({**base, "state": "unknown"}, "bad_state"),
        ({**base, "space_id": "Z-99"}, "unknown_space"),
        ({**base, "section": "B"}, "section_mismatch"),
        ({**base, "ts": "not-a-time"}, "bad_timestamp"),
        ({**base, "ts": "2026-12-05T10:00:00Z"}, "outside_trace_window"),
        ({k: v for k, v in base.items() if k != "event_id"}, "missing_event_id"),
        ({**base, "event_type": "weird"}, "unknown_event_type"),
    ]
    for event, expected in cases:
        assert etl.validate(event, SPACES, START, END) == expected, (event, expected)


def test_sessions_pair_occupancy_and_free():
    sensors = [
        {"event_id": "s1", "event_type": "space_transition", "ts": "2026-12-01T10:00:00Z",
         "space_id": "A-01", "section": "A", "state": "occupied"},
        {"event_id": "s2", "event_type": "space_transition", "ts": "2026-12-01T10:45:00Z",
         "space_id": "A-01", "section": "A", "state": "free"},
        {"event_id": "s3", "event_type": "space_transition", "ts": "2026-12-01T11:00:00Z",
         "space_id": "A-02", "section": "A", "state": "occupied"},
    ]
    gates = [{"event_id": "g1", "event_type": "gate_entry", "ts": "2026-12-01T10:00:30Z",
              "section": "A", "space_id": "A-01", "plate": "ABC1234"}]
    sessions = etl.build_sessions(sensors, gates)
    closed = [s for s in sessions if s["is_open"] == 0]
    open_ = [s for s in sessions if s["is_open"] == 1]
    assert len(closed) == 1 and len(open_) == 1
    assert closed[0]["duration_min"] == 45.0
    assert closed[0]["plate"] == "ABC1234"
    assert closed[0]["gate_matched"] == 1
    assert open_[0]["space_id"] == "A-02"


def test_window_occupancy_math():
    sessions = pd.DataFrame([
        {"session_id": "S1", "space_id": "A-01", "section": "A",
         "start_ts": "2026-12-01T10:00:00Z", "end_ts": "2026-12-01T10:30:00Z",
         "duration_min": 30.0, "is_open": 0},
    ])
    sessions["start"] = pd.to_datetime(sessions["start_ts"], utc=True)
    sessions["end"] = pd.to_datetime(sessions["end_ts"], utc=True)
    windows_df = windows.build_windows(sessions, {"A": 2})
    # a 30 minute stay in a 2 space section fills 15 of 30 space-minutes in each
    # of the two windows it spans. The stay ends exactly on the 10:30 boundary,
    # so that boundary window is kept with zero occupancy to count the exit.
    assert windows_df["occupied_space_minutes"].tolist() == [15.0, 15.0, 0.0]
    assert windows_df["capacity_space_minutes"].tolist() == [30, 30, 30]
    assert windows_df["occupancy_rate"].tolist() == [0.5, 0.5, 0.0]
    assert windows_df["sessions_started"].sum() == 1
    assert windows_df["sessions_ended"].sum() == 1


def test_overstay_threshold():
    sessions = pd.DataFrame([
        {"session_id": "S1", "section": "A", "space_id": "A-01", "duration_min": 240.0, "is_open": 0},
        {"session_id": "S2", "section": "A", "space_id": "A-02", "duration_min": 241.0, "is_open": 0},
        {"session_id": "S3", "section": "B", "space_id": "B-01", "duration_min": 600.0, "is_open": 1},
    ])
    long_stays = anomalies.overstays(sessions)
    assert list(long_stays["session_id"]) == ["S2"]


def test_capacity_breach_detection():
    frame = pd.DataFrame([
        {"window_start": "2026-12-01T10:00:00Z", "section": "A", "occupied_spaces_avg": 2.0, "spaces": 2},
        {"window_start": "2026-12-01T10:15:00Z", "section": "A", "occupied_spaces_avg": 2.5, "spaces": 2},
    ])
    breach = anomalies.capacity_breaches(frame)
    assert breach.shape[0] == 1
    assert breach.iloc[0]["occupied_spaces_avg"] == 2.5


def test_kafka_bus_has_reset_and_fails_clearly_without_the_client():
    import os
    from common import bus
    # stage 1 and stage 2 call bus.reset on whatever bus they get
    assert hasattr(bus.KafkaBus, "reset")
    previous = sys.modules.get("kafka", "absent")
    sys.modules["kafka"] = None            # make `import kafka` raise ImportError
    os.environ["KAFKA_BOOTSTRAP_SERVERS"] = "localhost:9092"
    try:
        try:
            bus.get_bus()
        except RuntimeError as exc:
            assert "requirements-optional.txt" in str(exc), exc
        else:
            raise AssertionError("expected a clear error, not a silent fallback")
    finally:
        if previous == "absent":
            sys.modules.pop("kafka", None)
        else:
            sys.modules["kafka"] = previous
        os.environ.pop("KAFKA_BOOTSTRAP_SERVERS", None)


def test_stale_gap_section_filter_is_named_and_reported():
    frame = pd.DataFrame([
        {"section": "A", "occupancy_rate": 0.40},
        {"section": "B", "occupancy_rate": 0.10},
    ])
    gaps = [{"space_id": "A-01", "section": "A", "silent_from": "x", "silent_to": "y", "hours": 5.0},
            {"space_id": "B-01", "section": "B", "silent_from": "x", "silent_to": "y", "hours": 6.0}]
    flagged, dropped = anomalies.stale_occupancy(frame, gaps)
    assert [g["space_id"] for g in flagged] == ["A-01"]
    assert dropped == 1
    assert anomalies.MIN_SECTION_OCCUPANCY == 0.20


def test_anomaly_rows_keep_every_anomaly():
    stale = [{"space_id": f"A-{i:02d}", "section": "A", "silent_from": "x", "silent_to": "y", "hours": 5.0}
             for i in range(120)]
    long_stays = pd.DataFrame([{"session_id": f"S{i}", "section": "A", "space_id": "A-01",
                                "start_ts": "2026-12-01T00:00:00Z", "duration_min": 300.0}
                               for i in range(150)])
    breaches = pd.DataFrame([{"window_start": "2026-12-01T00:00:00Z", "section": "A",
                              "occupied_spaces_avg": 41.0, "spaces": 40}])
    mismatches = [{"hour_start": "2026-12-01T09:00:00Z", "section": "A", "gate_entries": 10,
                   "sensor_starts": 2, "difference_pct": 80.0}]
    rows = anomalies.anomaly_rows(stale, long_stays, breaches, mismatches)
    assert len(rows) == 120 + 150 + 1 + 1
    assert {r["type"] for r in rows} == {"stale_occupancy", "overstay",
                                         "capacity_breach", "gate_mismatch"}


def main() -> int:
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_")]
    for test in tests:
        test()
        print(f"ok  {test.__name__}")
    print(f"\nall {len(tests)} tests passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
