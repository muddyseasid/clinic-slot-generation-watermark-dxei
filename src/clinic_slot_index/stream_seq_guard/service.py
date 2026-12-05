"""Public facade service for bounded stream sequence watermarks (M8)."""

from __future__ import annotations

import sqlite3

from clinic_slot_index.core.slot_wal_db import (
    ClinicShardConfig,
    SlotWalDatabase,
    load_shard_config,
    utc_now_iso,
)
from clinic_slot_index.schedule_feed_parser.contracts import SlotStatus
from clinic_slot_index.stream_seq_guard.contracts import (
    SlotSeqWatermark,
    StaleFeedError,
    StreamHighWatermark,
    WatermarkPruneResult,
)
from clinic_slot_index.stream_seq_guard.guard_engine import (
    evaluate_batch_staleness,
    parse_utc_timestamp,
    screen_zombie_events,
)

# Slot lifecycle states that mean a slot must never become bookable again.
TERMINAL_STATUSES = frozenset(
    {
        SlotStatus.REVOKED.value,
        SlotStatus.EXPIRED.value,
        SlotStatus.TOMBSTONED.value,
    }
)


class StreamSeqGuardService:
    """Persists bounded terminal/stream watermarks and enforces zombie + stale guards."""

    def __init__(
        self,
        db: SlotWalDatabase,
        config: ClinicShardConfig | None = None,
    ) -> None:
        self.db = db
        self.config = config or load_shard_config()

    # ------------------------------------------------------------------ reads
    def load_terminal_watermarks(self) -> dict[str, int]:
        """Return slot_id -> terminal_event_seq for all retained dead-slot watermarks."""
        with self.db.read_conn() as conn:
            rows = conn.execute(
                "SELECT slot_id, terminal_event_seq FROM slot_seq_watermarks"
            ).fetchall()
        return {row["slot_id"]: int(row["terminal_event_seq"]) for row in rows}

    def list_terminal_watermarks(self) -> tuple[SlotSeqWatermark, ...]:
        """Return full terminal watermark rows ordered by slot_id for audit/inspection."""
        with self.db.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT slot_id, terminal_event_seq, terminal_status, terminal_reason,
                       source_batch_id, generation_id, updated_at
                FROM slot_seq_watermarks
                ORDER BY slot_id ASC
                """
            ).fetchall()
        return tuple(
            SlotSeqWatermark(
                slot_id=row["slot_id"],
                terminal_event_seq=int(row["terminal_event_seq"]),
                terminal_status=row["terminal_status"],
                terminal_reason=row["terminal_reason"],
                source_batch_id=row["source_batch_id"],
                generation_id=row["generation_id"],
                updated_at=row["updated_at"],
            )
            for row in rows
        )

    def get_stream_high_watermark(self, source_system: str) -> StreamHighWatermark | None:
        """Read the high-water mark row for one upstream source system."""
        with self.db.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM stream_seq_high_watermarks WHERE source_system = ?",
                (source_system,),
            ).fetchone()
        if row is None:
            return None
        return StreamHighWatermark(
            source_system=row["source_system"],
            high_event_seq=int(row["high_event_seq"]),
            last_event_id=row["last_event_id"],
            last_batch_id=row["last_batch_id"],
            generation_id=row["generation_id"],
            updated_at=row["updated_at"],
        )

    # --------------------------------------------------------------- screening
    def screen_events(self, events):
        """Screen raw parsed events against retained terminal watermarks."""
        watermarks = self.load_terminal_watermarks()
        return screen_zombie_events(events, watermarks)

    def build_staleness_verdict(
        self,
        source_system: str,
        emitted_at_raw: str | None,
        max_incoming_event_seq: int | None,
        arrived_at_iso: str | None = None,
    ):
        """Evaluate staleness without raising (used by the validate dry-run API)."""
        import datetime as dt

        arrived = (
            parse_utc_timestamp(arrived_at_iso)
            if arrived_at_iso
            else dt.datetime.now(dt.timezone.utc)
        )
        emitted = parse_utc_timestamp(emitted_at_raw) if emitted_at_raw else None
        current = self.get_stream_high_watermark(source_system)
        return evaluate_batch_staleness(
            emitted_at=emitted,
            arrived_at=arrived,
            max_incoming_event_seq=max_incoming_event_seq,
            stream_high_event_seq=current.high_event_seq if current else None,
            tolerance_seconds=self.config.stale_feed_tolerance_seconds,
        )

    def assert_batch_fresh(
        self,
        source_system: str,
        emitted_at_raw: str | None,
        max_incoming_event_seq: int | None,
        arrived_at_iso: str | None = None,
    ):
        """Raise StaleFeedError when a supplemental batch is outside tolerance.

        Raising before any generation work begins guarantees stale packets never
        advance the active pointer or create an invalid generation.
        """
        verdict = self.build_staleness_verdict(
            source_system=source_system,
            emitted_at_raw=emitted_at_raw,
            max_incoming_event_seq=max_incoming_event_seq,
            arrived_at_iso=arrived_at_iso,
        )
        if verdict.is_stale:
            raise StaleFeedError(
                reason_code=verdict.reason_code or "STALE_FEED",
                detail=verdict.detail or "Feed batch is stale",
                batch_age_seconds=verdict.batch_age_seconds,
            )
        return verdict

    # ----------------------------------------------------------------- writes
    def record_terminal_slots(
        self,
        dead_slots,
        terminal_reason: str,
        source_batch_id: str,
        generation_id: str,
    ) -> int:
        """Transactionally persist terminal watermarks for a revoke/reap generation."""
        with self.db.write_tx() as conn:
            return self.upsert_terminal_watermarks(
                conn=conn,
                dead_slots=dead_slots,
                terminal_reason=terminal_reason,
                source_batch_id=source_batch_id,
                generation_id=generation_id,
            )

    def record_stream_high_watermark(
        self,
        source_system: str,
        max_event_seq: int,
        last_event_id: str,
        batch_id: str,
        generation_id: str,
    ) -> bool:
        """Transactionally advance a source-system high-water mark (monotonic only)."""
        with self.db.write_tx() as conn:
            return self.advance_stream_high_watermark(
                conn=conn,
                source_system=source_system,
                max_event_seq=max_event_seq,
                last_event_id=last_event_id,
                batch_id=batch_id,
                generation_id=generation_id,
            )

    def upsert_terminal_watermarks(
        self,
        conn: sqlite3.Connection,
        dead_slots,
        terminal_reason: str,
        source_batch_id: str,
        generation_id: str,
    ) -> int:
        """Record/raise terminal watermarks for revoked/expired/tombstoned slots.

        Must run inside the caller's write transaction so watermark state and the
        generation switch commit atomically. The highest observed event_seq wins
        so repeated revoke/reap cycles keep the strongest anti-resurrection guard.
        """
        now = utc_now_iso()
        written = 0
        for slot in dead_slots:
            if slot.status.value not in TERMINAL_STATUSES:
                continue
            conn.execute(
                """
                INSERT INTO slot_seq_watermarks (
                    slot_id, terminal_event_seq, terminal_status, terminal_reason,
                    source_batch_id, generation_id, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(slot_id) DO UPDATE SET
                    terminal_event_seq = MAX(
                        slot_seq_watermarks.terminal_event_seq,
                        excluded.terminal_event_seq
                    ),
                    terminal_status = excluded.terminal_status,
                    terminal_reason = excluded.terminal_reason,
                    source_batch_id = excluded.source_batch_id,
                    generation_id = excluded.generation_id,
                    updated_at = excluded.updated_at
                """,
                (
                    slot.slot_id,
                    int(slot.event_seq),
                    slot.status.value,
                    terminal_reason,
                    source_batch_id,
                    generation_id,
                    now,
                ),
            )
            written += 1
        return written

    def advance_stream_high_watermark(
        self,
        conn: sqlite3.Connection,
        source_system: str,
        max_event_seq: int,
        last_event_id: str,
        batch_id: str,
        generation_id: str,
    ) -> bool:
        """Advance the per-source high-water mark only when seq strictly increases."""
        now = utc_now_iso()
        cursor = conn.execute(
            """
            INSERT INTO stream_seq_high_watermarks (
                source_system, high_event_seq, last_event_id, last_batch_id,
                generation_id, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_system) DO UPDATE SET
                high_event_seq = excluded.high_event_seq,
                last_event_id = excluded.last_event_id,
                last_batch_id = excluded.last_batch_id,
                generation_id = excluded.generation_id,
                updated_at = excluded.updated_at
            WHERE excluded.high_event_seq > stream_seq_high_watermarks.high_event_seq
            """,
            (source_system, int(max_event_seq), last_event_id, batch_id, generation_id, now),
        )
        return cursor.rowcount > 0

    def prune_terminal_watermarks(
        self,
        retained_slot_ids: frozenset[str] | set[str] | None = None,
        evict_to_capacity: bool = True,
    ) -> WatermarkPruneResult:
        """Bound watermark memory without weakening the anti-resurrection anchor.

        Terminal watermarks are the only thing standing between a purged dead slot
        and a late low-seq resurrection, so they are retained even after the slot's
        rows are physically gone. The table is still strictly bounded: when it grows
        past ``max_slot_watermarks`` the oldest entries (lowest terminal_event_seq,
        i.e. the most ancient scheduling cycles) are evicted first. This is the
        explicit degradation path that prevents unbounded shard retrieval memory.

        ``retained_slot_ids`` is accepted for API symmetry and may be None; it never
        triggers deletion of a guard anchor because dead slots are intentionally
        absent from the active generation.
        """
        del retained_slot_ids
        with self.db.write_tx() as conn:
            evicted = 0
            if evict_to_capacity:
                count_row = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM slot_seq_watermarks"
                ).fetchone()
                overflow = int(count_row["cnt"]) - self.config.max_slot_watermarks
                if overflow > 0:
                    stale_rows = conn.execute(
                        """
                        SELECT slot_id FROM slot_seq_watermarks
                        ORDER BY terminal_event_seq ASC, slot_id ASC
                        LIMIT ?
                        """,
                        (overflow,),
                    ).fetchall()
                    for row in stale_rows:
                        conn.execute(
                            "DELETE FROM slot_seq_watermarks WHERE slot_id = ?",
                            (row["slot_id"],),
                        )
                        evicted += 1

            remaining_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM slot_seq_watermarks"
            ).fetchone()
            source_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM stream_seq_high_watermarks"
            ).fetchone()
            remaining = int(remaining_row["cnt"])
            source_count = int(source_row["cnt"])
        return WatermarkPruneResult(
            pruned_terminal_watermarks=0,
            remaining_terminal_watermarks=remaining,
            evicted_by_capacity=evicted,
            source_system_count=source_count,
        )
