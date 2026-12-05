"""Pure decision logic for bounded stream sequence watermarks and zombie blocking (M8)."""

from __future__ import annotations

import datetime as dt

from clinic_slot_index.schedule_feed_parser.contracts import (
    RawSlotDeltaEvent,
    RejectedFeedRecord,
    SlotOperation,
)
from clinic_slot_index.stream_seq_guard.contracts import StalenessVerdict

# Acceptable UTC ISO-8601 suffixes emitted by HIS schedulers.
_ISO_FORMATS = (
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S.%fZ",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f%z",
)


def parse_utc_timestamp(raw: str) -> dt.datetime | None:
    """Parse a UTC ISO-8601 timestamp; return None when the value is unparseable."""
    text = (raw or "").strip()
    if not text:
        return None
    candidate = text
    if candidate.endswith("Z"):
        for fmt in _ISO_FORMATS[:2]:
            try:
                return dt.datetime.strptime(candidate, fmt).replace(tzinfo=dt.timezone.utc)
            except ValueError:
                continue
    try:
        parsed = dt.datetime.fromisoformat(candidate.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def evaluate_batch_staleness(
    emitted_at: dt.datetime | None,
    arrived_at: dt.datetime,
    max_incoming_event_seq: int | None,
    stream_high_event_seq: int | None,
    tolerance_seconds: int,
) -> StalenessVerdict:
    """Decide whether a supplemental feed batch is too stale to accept.

    A batch is stale when either:
      * it carries an emitted_at older than ``arrived_at - tolerance`` (late
        catch-up packet past the tolerated delivery window), or
      * every event_seq in it is below the source's already-observed
        high-water mark (replayed / out-of-band old packet).

    Stale batches must be intercepted without advancing any generation.
    """
    age_seconds: float | None = None
    if emitted_at is not None:
        age_seconds = max(0.0, (arrived_at - emitted_at).total_seconds())
        if age_seconds > tolerance_seconds:
            return StalenessVerdict(
                is_stale=True,
                reason_code="STALE_FEED_OUTSIDE_TOLERANCE_WINDOW",
                detail=(
                    f"Feed emitted {age_seconds:.0f}s before arrival exceeds tolerance "
                    f"of {tolerance_seconds}s"
                ),
                batch_age_seconds=age_seconds,
                stream_high_event_seq=stream_high_event_seq,
                max_incoming_event_seq=max_incoming_event_seq,
            )

    if (
        stream_high_event_seq is not None
        and max_incoming_event_seq is not None
        and max_incoming_event_seq < stream_high_event_seq
    ):
        return StalenessVerdict(
            is_stale=True,
            reason_code="STALE_FEED_BELOW_STREAM_HIGH_WATERMARK",
            detail=(
                f"Max incoming event_seq={max_incoming_event_seq} is below observed "
                f"stream high-water mark={stream_high_event_seq}"
            ),
            batch_age_seconds=age_seconds,
            stream_high_event_seq=stream_high_event_seq,
            max_incoming_event_seq=max_incoming_event_seq,
        )

    return StalenessVerdict(
        is_stale=False,
        reason_code=None,
        detail=None,
        batch_age_seconds=age_seconds,
        stream_high_event_seq=stream_high_event_seq,
        max_incoming_event_seq=max_incoming_event_seq,
    )


def screen_zombie_events(
    events: list[RawSlotDeltaEvent],
    terminal_watermarks: dict[str, int],
) -> tuple[list[RawSlotDeltaEvent], list[RejectedFeedRecord]]:
    """Refuse late low/equal-seq mutations targeting a terminal (dead) slot.

    ``terminal_watermarks`` maps slot_id -> terminal_event_seq for slots that
    were revoked or reaped. A mutation whose event_seq is at or below the
    terminal watermark can never legitimately re-activate the slot, regardless
    of whether the slot row still exists or has been physically purged.

    DELETE on a dead slot is harmless idempotence and is allowed to flow through
    the normal delete path instead of being reported as a zombie.
    """
    live_events: list[RawSlotDeltaEvent] = []
    blocked: list[RejectedFeedRecord] = []
    for event in events:
        terminal_seq = terminal_watermarks.get(event.slot_id)
        if terminal_seq is None:
            live_events.append(event)
            continue
        if event.op_type == SlotOperation.DELETE.value:
            live_events.append(event)
            continue
        if event.event_seq <= terminal_seq:
            blocked.append(
                RejectedFeedRecord(
                    event_id=event.event_id,
                    slot_id=event.slot_id,
                    event_seq=event.event_seq,
                    reason_code="ZOMBIE_SLOT_BLOCKED",
                    detail=(
                        f"Late {event.op_type} event_seq={event.event_seq} cannot resurrect "
                        f"slot terminated at event_seq={terminal_seq}"
                    ),
                )
            )
            continue
        live_events.append(event)
    return live_events, blocked
