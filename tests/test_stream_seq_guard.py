"""Unit tests for M8 stream_seq_guard: zombie blocking, staleness, bounded watermarks."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
import tempfile
import unittest

from clinic_slot_index.core.slot_wal_db import ClinicShardConfig, SlotWalDatabase
from clinic_slot_index.schedule_feed_parser.contracts import (
    RawSlotDeltaEvent,
    SlotStatus,
)
from clinic_slot_index.stream_seq_guard import (
    StaleFeedError,
    StreamSeqGuardService,
    evaluate_batch_staleness,
    screen_zombie_events,
)


def _raw_event(slot_id: str, event_seq: int, op_type: str = "UPSERT") -> RawSlotDeltaEvent:
    return RawSlotDeltaEvent(
        event_id=f"evt-{slot_id}-{event_seq}",
        slot_id=slot_id,
        event_seq=event_seq,
        op_type=op_type,
        campus_id="NORTH",
        device_id="MRI-N02",
        modality="MRI",
        service_date="2026-06-15",
        start_min=540,
        end_min=585,
        capacity=2,
        booked_count=0,
        exam_tags=("brain_mri",),
        requires_fasting=False,
        contrast_capable=True,
        wheelchair_accessible=True,
        urgency_score=1.0,
        device_load_affinity=1.0,
        travel_penalty_km=1.0,
    )


class TestGuardEngine(unittest.TestCase):
    """Pure decision logic for staleness and zombie screening."""

    def test_low_and_equal_seq_zombie_mutations_are_blocked(self) -> None:
        """A late UPSERT/UPDATE at or below terminal seq cannot revive a dead slot."""
        watermarks = {"SLOT-A": 12}
        events = [
            _raw_event("SLOT-A", 5),   # below terminal -> block
            _raw_event("SLOT-A", 12),  # equal terminal -> block
            _raw_event("SLOT-A", 13),  # above terminal -> allowed
            _raw_event("SLOT-B", 1),   # no watermark -> allowed
        ]
        surviving, blocked = screen_zombie_events(events, watermarks)
        blocked_ids = {(r.slot_id, r.event_seq) for r in blocked}
        self.assertEqual(blocked_ids, {("SLOT-A", 5), ("SLOT-A", 12)})
        self.assertEqual(
            sorted(e.slot_id for e in surviving),
            ["SLOT-A", "SLOT-B"],
        )
        self.assertTrue(all(r.reason_code == "ZOMBIE_SLOT_BLOCKED" for r in blocked))

    def test_delete_on_dead_slot_is_idempotent_not_zombie(self) -> None:
        """Deleting an already-terminal slot is harmless and must pass through."""
        events = [_raw_event("SLOT-A", 3, op_type="DELETE")]
        surviving, blocked = screen_zombie_events(events, {"SLOT-A": 12})
        self.assertEqual(len(surviving), 1)
        self.assertEqual(blocked, [])

    def test_staleness_tolerance_window_and_stream_hwm(self) -> None:
        """Both the time window and the stream high-water mark can flag a stale batch."""
        now = dt.datetime(2026, 6, 15, 12, 0, 0, tzinfo=dt.timezone.utc)
        old = now - dt.timedelta(hours=48)

        time_verdict = evaluate_batch_staleness(
            emitted_at=old,
            arrived_at=now,
            max_incoming_event_seq=100,
            stream_high_event_seq=None,
            tolerance_seconds=3600,
        )
        self.assertTrue(time_verdict.is_stale)
        self.assertEqual(time_verdict.reason_code, "STALE_FEED_OUTSIDE_TOLERANCE_WINDOW")

        hwm_verdict = evaluate_batch_staleness(
            emitted_at=None,
            arrived_at=now,
            max_incoming_event_seq=19,
            stream_high_event_seq=50,
            tolerance_seconds=3600,
        )
        self.assertTrue(hwm_verdict.is_stale)
        self.assertEqual(hwm_verdict.reason_code, "STALE_FEED_BELOW_STREAM_HIGH_WATERMARK")

        fresh = evaluate_batch_staleness(
            emitted_at=now - dt.timedelta(minutes=5),
            arrived_at=now,
            max_incoming_event_seq=60,
            stream_high_event_seq=50,
            tolerance_seconds=3600,
        )
        self.assertFalse(fresh.is_stale)


class TestStreamSeqGuardService(unittest.TestCase):
    """Persistence, monotonic HWM, capacity-bounded pruning, and stale assertions."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SlotWalDatabase(Path(self._tmp.name) / "guard.db")
        self.config = ClinicShardConfig(
            service_name="svc",
            schema_version="1.0",
            campuses=("NORTH",),
            modalities=("MRI",),
            time_bands={"EARLY": (420, 540)},
            min_slot_duration_min=10,
            max_slot_duration_min=180,
            ranking_weights={},
            bm25_k1=1.2,
            bm25_b=0.75,
            retain_tombstone_generations=1,
            default_cutoff_date="2026-06-15",
            default_cutoff_minute=540,
            stale_feed_tolerance_seconds=3600,
            max_slot_watermarks=3,
            default_db_path=str(Path(self._tmp.name) / "guard.db"),
        )
        self.guard = StreamSeqGuardService(self.db, self.config)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _slot(self, slot_id: str, event_seq: int, status: SlotStatus):
        from clinic_slot_index.schedule_feed_parser.contracts import NormalizedSlotRecord

        return NormalizedSlotRecord(
            slot_id=slot_id,
            event_seq=event_seq,
            campus_id="NORTH",
            device_id="MRI-N02",
            modality="MRI",
            service_date="2026-06-15",
            start_min=540,
            end_min=585,
            capacity=2,
            booked_count=0,
            exam_tags=("brain_mri",),
            requires_fasting=False,
            contrast_capable=True,
            wheelchair_accessible=True,
            urgency_score=1.0,
            device_load_affinity=1.0,
            travel_penalty_km=1.0,
            status=status,
        )

    def test_terminal_watermark_upsert_keeps_max_seq(self) -> None:
        """Repeated revoke/reap cycles retain the strongest (highest) terminal seq."""
        self.guard.record_terminal_slots(
            [self._slot("S1", 12, SlotStatus.REVOKED)],
            terminal_reason="OUTAGE:FAULT",
            source_batch_id="t1",
            generation_id="gen-0002",
        )
        self.guard.record_terminal_slots(
            [self._slot("S1", 9, SlotStatus.REVOKED)],
            terminal_reason="OUTAGE:FAULT2",
            source_batch_id="t2",
            generation_id="gen-0003",
        )
        self.assertEqual(self.guard.load_terminal_watermarks(), {"S1": 12})

    def test_capacity_pruning_evicts_oldest_and_keeps_table_bounded(self) -> None:
        """Watermark table never exceeds max_slot_watermarks; oldest seq is evicted."""
        for idx, seq in enumerate((30, 10, 20)):
            self.guard.record_terminal_slots(
                [self._slot(f"S{idx}", seq, SlotStatus.EXPIRED)],
                terminal_reason="REAP",
                source_batch_id=f"r{idx}",
                generation_id=f"gen-{idx}",
            )
        # One more pushes past capacity 3.
        self.guard.record_terminal_slots(
            [self._slot("S3", 40, SlotStatus.TOMBSTONED)],
            terminal_reason="REAP",
            source_batch_id="r3",
            generation_id="gen-4",
        )
        summary = self.guard.prune_terminal_watermarks()
        self.assertEqual(summary.remaining_terminal_watermarks, 3)
        self.assertEqual(summary.evicted_by_capacity, 1)
        remaining = self.guard.load_terminal_watermarks()
        # Lowest terminal seq (10) is evicted; anchors for purged slots are otherwise kept.
        self.assertNotIn("S1", remaining)
        self.assertEqual(remaining, {"S0": 30, "S2": 20, "S3": 40})

    def test_stream_high_watermark_is_monotonic(self) -> None:
        """A lower seq never moves the stream HWM; a higher seq does."""
        self.guard.record_stream_high_watermark("HIS", 50, "e50", "b1", "gen-1")
        self.guard.record_stream_high_watermark("HIS", 40, "e40", "b2", "gen-2")
        self.assertEqual(self.guard.get_stream_high_watermark("HIS").high_event_seq, 50)
        self.guard.record_stream_high_watermark("HIS", 70, "e70", "b3", "gen-3")
        self.assertEqual(self.guard.get_stream_high_watermark("HIS").high_event_seq, 70)

    def test_assert_batch_fresh_raises_on_ancient_emitted_at(self) -> None:
        """An expired emitted_at raises StaleFeedError without touching generations."""
        with self.assertRaises(StaleFeedError) as ctx:
            self.guard.assert_batch_fresh(
                source_system="HIS",
                emitted_at_raw="2000-01-01T00:00:00Z",
                max_incoming_event_seq=100,
            )
        self.assertEqual(ctx.exception.reason_code, "STALE_FEED_OUTSIDE_TOLERANCE_WINDOW")


if __name__ == "__main__":
    unittest.main()
