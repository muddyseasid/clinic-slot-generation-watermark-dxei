"""M8 stream_seq_guard: bounded sequence watermarks, zombie blocking, stale-feed guard."""

from clinic_slot_index.stream_seq_guard.contracts import (
    SlotSeqWatermark,
    StaleFeedError,
    StalenessVerdict,
    StreamHighWatermark,
    WatermarkPruneResult,
    ZombieBlockedEvent,
)
from clinic_slot_index.stream_seq_guard.guard_engine import (
    evaluate_batch_staleness,
    parse_utc_timestamp,
    screen_zombie_events,
)
from clinic_slot_index.stream_seq_guard.service import StreamSeqGuardService

__all__ = [
    "SlotSeqWatermark",
    "StaleFeedError",
    "StalenessVerdict",
    "StreamHighWatermark",
    "StreamSeqGuardService",
    "WatermarkPruneResult",
    "ZombieBlockedEvent",
    "evaluate_batch_staleness",
    "parse_utc_timestamp",
    "screen_zombie_events",
]
