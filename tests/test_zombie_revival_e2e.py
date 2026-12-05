"""End-to-end acceptance for anti-zombie sequence watermarks and stale-feed guards.

All assertions read back through the real query entrypoint (HTTP /api/query/slots)
and the audit ledger, matching the operational acceptance path.
"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from clinic_slot_index.cli import build_runtime, publish_feed_with_guards
from clinic_slot_index.exam_query_planner.contracts import SlotQueryRequest
from clinic_slot_index.outage_revoke_ctrl.contracts import OutageRevocationRequest
from clinic_slot_index.server import create_http_server
from clinic_slot_index.stale_slot_reaper.contracts import ReaperRequest
from clinic_slot_index.stream_seq_guard import StaleFeedError

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
DEAD_SLOT = "NORTH-MRI02-20260615-0900"
ALIVE_SLOT = "SOUTH-MRI01-20260615-1400"


def _http_json(base_url, method, path, payload=None):
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = Request(f"{base_url}{path}", data=body, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def _zombie_feed(event_seq: int, source_system: str, emitted_at: str | None = None,
                 batch_id: str | None = None) -> dict:
    body = {
        "feed_batch_id": batch_id or f"feed-zombie-{event_seq}",
        "source_system": source_system,
        "service_date": "2026-06-15",
        "events": [
            {
                "event_id": f"evt-z-{event_seq}",
                "slot_id": DEAD_SLOT,
                "event_seq": event_seq,
                "op_type": "UPSERT",
                "campus_id": "NORTH",
                "device_id": "MRI-N02",
                "modality": "MRI",
                "service_date": "2026-06-15",
                "start_min": 540,
                "end_min": 585,
                "capacity": 2,
                "booked_count": 0,
                "exam_tags": ["brain_mri", "3t_high_res"],
                "requires_fasting": False,
                "contrast_capable": True,
                "wheelchair_accessible": True,
                "urgency_score": 900.0,
                "device_load_affinity": 3.0,
                "travel_penalty_km": 3.0,
            }
        ],
    }
    if emitted_at:
        body["emitted_at"] = emitted_at
    return body


class TestZombieResurrectionGuardE2E(unittest.TestCase):
    """Revoke -> reap -> late packet must never resurrect a dead bookable slot."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "zombie.db"
        self.rt = build_runtime(self.db_path)
        normal = self.rt.feed_parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        publish_feed_with_guards(self.rt, normal)
        # Surgical revoke of MRI-N02 (kills two slots incl. DEAD_SLOT at event_seq=12).
        self.rt.outage_ctrl.revoke_device_outage(
            OutageRevocationRequest(
                outage_ticket_id="MAINT-ZOMBIE-01",
                campus_id="NORTH",
                device_id="MRI-N02",
                service_date="2026-06-15",
                window_start_min=540,
                window_end_min=630,
                reason_code="HELIUM_QUENCH",
            )
        )
        # Physical compaction purges the revoked tombstones entirely.
        self.rt.slot_reaper.reap_and_compact(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=630, purge_tombstones=True)
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _mri_hits(self):
        resp = self.rt.query_planner.query_one(
            SlotQueryRequest(query_id="q", exam_query="brain_mri", modality="MRI", top_k=10)
        )
        return [hit.slot_id for hit in resp.hits]

    def test_terminal_watermark_survives_physical_purge(self) -> None:
        """Even after slot rows are purged, the terminal seq watermark is retained."""
        watermarks = self.rt.stream_guard.load_terminal_watermarks()
        self.assertEqual(watermarks[DEAD_SLOT], 12)
        self.assertNotIn(DEAD_SLOT, self._mri_hits())

    def test_late_low_seq_update_does_not_resurrect_via_service(self) -> None:
        """A late UPSERT at/under terminal seq is blocked, not indexed or queryable."""
        for stale_seq in (5, 12):
            payload = self.rt.feed_parser.build_payload(
                _zombie_feed(stale_seq, "LATE-REPLAY-SRC", batch_id=f"feed-z-{stale_seq}")
            )
            validation, _gen, _receipt = publish_feed_with_guards(self.rt, payload)
            blocked = {r.slot_id for r in validation.zombie_blocked_records}
            self.assertIn(DEAD_SLOT, blocked)
            self.assertEqual(validation.accepted_slots, ())
            self.assertNotIn(DEAD_SLOT, self._mri_hits())

        report = self.rt.ledger_audit.run_audit()
        self.assertTrue(report.passed)
        self.assertEqual(report.zombie_slot_ids, ())
        self.assertEqual(report.ghost_slot_ids, ())
        self.assertGreaterEqual(report.terminal_watermark_count, 2)

    def test_stale_packet_outside_tolerance_window_advances_no_generation(self) -> None:
        """An ancient emitted_at batch is rejected before any generation is created."""
        before = self.rt.gen_switcher.get_active_pointer()
        payload = self.rt.feed_parser.build_payload(
            _zombie_feed(30, "LATE-REPLAY-SRC", emitted_at="2000-01-01T00:00:00Z")
        )
        with self.assertRaises(StaleFeedError) as ctx:
            publish_feed_with_guards(self.rt, payload)
        self.assertEqual(ctx.exception.reason_code, "STALE_FEED_OUTSIDE_TOLERANCE_WINDOW")
        after = self.rt.gen_switcher.get_active_pointer()
        self.assertEqual(after.generation_id, before.generation_id)
        self.assertEqual(after.pointer_epoch, before.pointer_epoch)

    def test_replay_below_stream_hwm_blocked_without_generation_change(self) -> None:
        """A whole batch below the source high-water mark cannot advance the pointer."""
        # Normal feed established HWM 19 for HIS-IMAGING-SCHEDULER.
        hwm = self.rt.stream_guard.get_stream_high_watermark("HIS-IMAGING-SCHEDULER")
        self.assertEqual(hwm.high_event_seq, 19)
        before = self.rt.gen_switcher.get_active_pointer()
        payload = self.rt.feed_parser.build_payload(
            _zombie_feed(18, "HIS-IMAGING-SCHEDULER", batch_id="feed-replay-18")
        )
        with self.assertRaises(StaleFeedError) as ctx:
            publish_feed_with_guards(self.rt, payload)
        self.assertEqual(ctx.exception.reason_code, "STALE_FEED_BELOW_STREAM_HIGH_WATERMARK")
        after = self.rt.gen_switcher.get_active_pointer()
        self.assertEqual(after.generation_id, before.generation_id)
        self.assertEqual(after.pointer_epoch, before.pointer_epoch)

    def test_legit_fresh_high_seq_update_for_alive_slot_still_publishes(self) -> None:
        """Guards only block dead-slot/stale writes; normal high-seq updates flow through."""
        good = {
            "feed_batch_id": "feed-legit",
            "source_system": "HIS-IMAGING-SCHEDULER",
            "service_date": "2026-06-15",
            "events": [
                {
                    "event_id": "evt-legit",
                    "slot_id": ALIVE_SLOT,
                    "event_seq": 100,
                    "op_type": "UPDATE",
                    "campus_id": "SOUTH",
                    "device_id": "MRI-S01",
                    "modality": "MRI",
                    "service_date": "2026-06-15",
                    "start_min": 840,
                    "end_min": 885,
                    "capacity": 3,
                    "booked_count": 2,
                    "exam_tags": ["brain_mri", "3t_high_res"],
                    "requires_fasting": False,
                    "contrast_capable": True,
                    "wheelchair_accessible": True,
                    "urgency_score": 830.0,
                    "device_load_affinity": 2.2,
                    "travel_penalty_km": 9.8,
                }
            ],
        }
        validation, gen, _receipt = publish_feed_with_guards(
            self.rt, self.rt.feed_parser.build_payload(good)
        )
        self.assertEqual([s.slot_id for s in validation.accepted_slots], [ALIVE_SLOT])
        self.assertEqual(validation.zombie_blocked_records, ())
        self.assertIn(ALIVE_SLOT, self._mri_hits())
        self.assertEqual(
            self.rt.stream_guard.get_stream_high_watermark("HIS-IMAGING-SCHEDULER").high_event_seq,
            100,
        )
        self.assertTrue(self.rt.ledger_audit.run_audit().passed)


class TestZombieGuardHttpAcceptance(unittest.TestCase):
    """Acceptance through the live HTTP query and audit entrypoints."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "http_zombie.db"
        self.server = create_http_server("127.0.0.1", 0, self.db_path)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"
        normal = json.loads((SAMPLE_DIR / "clinic_shift_feed_normal.json").read_text("utf-8"))
        code, _ = _http_json(self.base, "POST", "/api/index/publish", normal)
        self.assertEqual(code, 200)
        outage = {
            "outage_ticket_id": "MAINT-HTTP-01",
            "campus_id": "NORTH",
            "device_id": "MRI-N02",
            "service_date": "2026-06-15",
            "window_start_min": 540,
            "window_end_min": 630,
            "reason_code": "HELIUM_QUENCH",
        }
        code, _ = _http_json(self.base, "POST", "/api/outage/revoke", outage)
        self.assertEqual(code, 200)
        code, _ = _http_json(
            self.base,
            "POST",
            "/api/reaper/compact",
            {"cutoff_date": "2026-06-15", "cutoff_minute": 630},
        )
        self.assertEqual(code, 200)

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self._tmp.cleanup()

    def test_http_query_and_audit_confirm_zero_zombies_after_late_packets(self) -> None:
        """Full HTTP path: stale packet 422, zombie packet blocked, audit stays clean."""
        # Stale packet outside tolerance -> 422 and no pointer advance.
        stale = _zombie_feed(30, "LATE-REPLAY-SRC", emitted_at="2000-01-01T00:00:00Z")
        code, stale_resp = _http_json(self.base, "POST", "/api/index/publish", stale)
        self.assertEqual(code, 422)
        self.assertFalse(stale_resp["generation_advanced"])

        # Zombie packet (isolated source so only terminal watermark rule applies).
        zombie = _zombie_feed(11, "LATE-REPLAY-SRC")
        code, pub = _http_json(self.base, "POST", "/api/index/publish", zombie)
        self.assertEqual(code, 200)
        blocked = {r["slot_id"] for r in pub["validation"]["zombie_blocked_records"]}
        self.assertIn(DEAD_SLOT, blocked)
        self.assertEqual(pub["validation"]["accepted_count"], 0)

        # Read back through the real query entrypoint: dead slot must be absent.
        code, query = _http_json(
            self.base,
            "POST",
            "/api/query/slots",
            {"query_id": "mri", "exam_query": "brain_mri", "modality": "MRI", "top_k": 10},
        )
        self.assertEqual(code, 200)
        hit_ids = {hit["slot_id"] for hit in query["hits"]}
        self.assertNotIn(DEAD_SLOT, hit_ids)
        self.assertIn(ALIVE_SLOT, hit_ids)

        # Audit ledger must continuously report zero ghosts and zero zombies.
        code, audit = _http_json(self.base, "GET", "/api/audit/ledger")
        self.assertEqual(code, 200)
        self.assertTrue(audit["passed"])
        self.assertEqual(audit["ghost_slot_ids"], [])
        self.assertEqual(audit["zombie_slot_ids"], [])
        self.assertGreaterEqual(audit["terminal_watermark_count"], 2)

        code, active = _http_json(self.base, "GET", "/api/generation/active")
        self.assertEqual(code, 200)
        self.assertLessEqual(
            active["watermark_stats"]["terminal_watermarks"],
            active["watermark_stats"]["max_slot_watermarks"],
        )


if __name__ == "__main__":
    unittest.main()
