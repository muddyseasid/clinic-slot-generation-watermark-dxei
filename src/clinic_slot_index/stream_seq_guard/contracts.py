"""Public data contracts for the bounded stream sequence guard (M8).

The guard prevents two resurrection / stale-write hazards without retaining the
full per-slot event history forever:

1. A slot that was surgically revoked (M5) or reaped/expired (M6) keeps a
   *terminal* sequence watermark. Any later UPSERT/UPDATE carrying an event_seq
   at or below that watermark is a zombie write and must never re-enter the
   bookable inverted index.
2. Each upstream source_system has a stream-level high-water mark. A supplemental
   batch whose events are all older than the observed high-water mark is a stale
   catch-up packet. It is intercepted as a whole and must never advance the
   generation pointer (no invalid generation is produced).

Both tables are intentionally small and bounded: terminal watermarks are pruned
by the reaper once their slot has been physically purged for the configured
retention window, and a hard capacity cap guarantees shard retrieval memory
cannot grow without limit.
"""

from __future__ import annotations

import dataclasses
from typing import Any


class StaleFeedError(ValueError):
    """Raised when an incoming feed batch exceeds the tolerated staleness window.

    The batch must be rejected before any generation is staged or promoted, so no
    invalid generation is ever advanced.
    """

    def __init__(self, reason_code: str, detail: str, batch_age_seconds: float | None = None) -> None:
        self.reason_code = reason_code
        self.detail = detail
        self.batch_age_seconds = batch_age_seconds
        super().__init__(f"{reason_code}: {detail}")


@dataclasses.dataclass(frozen=True)
class SlotSeqWatermark:
    """Terminal sequence watermark for a revoked / reaped / expired slot."""

    slot_id: str
    terminal_event_seq: int
    terminal_status: str
    terminal_reason: str
    source_batch_id: str
    generation_id: str
    updated_at: str


@dataclasses.dataclass(frozen=True)
class StreamHighWatermark:
    """Monotonic per-source-system high event_seq watermark."""

    source_system: str
    high_event_seq: int
    last_event_id: str
    last_batch_id: str
    generation_id: str
    updated_at: str


@dataclasses.dataclass(frozen=True)
class ZombieBlockedEvent:
    """A late mutation refused because it would resurrect a terminal (dead) slot."""

    event_id: str
    slot_id: str
    event_seq: int
    reason_code: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class StalenessVerdict:
    """Result of evaluating a feed batch against the tolerated staleness window."""

    is_stale: bool
    reason_code: str | None
    detail: str | None
    batch_age_seconds: float | None
    stream_high_event_seq: int | None
    max_incoming_event_seq: int | None

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class WatermarkPruneResult:
    """Summary of bounded watermark table pruning performed after compaction."""

    pruned_terminal_watermarks: int
    remaining_terminal_watermarks: int
    evicted_by_capacity: int
    source_system_count: int

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)
