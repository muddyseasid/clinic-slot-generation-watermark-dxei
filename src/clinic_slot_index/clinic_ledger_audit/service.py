"""Public facade service for slot conservation auditing and atomic snapshot export (M7)."""

from __future__ import annotations

from pathlib import Path

from clinic_slot_index.clinic_ledger_audit.contracts import (
    AuditFinding,
    LedgerAuditReport,
    SnapshotExportReceipt,
)
from clinic_slot_index.clinic_ledger_audit.ledger_auditor import (
    collect_snapshot_payload,
    compute_conservation_summary,
    count_stream_high_watermarks,
    count_terminal_watermarks,
    detect_active_overlaps,
    detect_ghost_postings,
    detect_zombie_revivals,
    trace_generation_lineage,
    verify_generation_digest,
)
from clinic_slot_index.core.slot_wal_db import (
    SlotWalDatabase,
    atomic_write_json,
    stable_sha256,
    utc_now_iso,
)
from clinic_slot_index.slot_gen_switcher.service import SlotGenerationSwitcherService
from clinic_slot_index.stream_seq_guard.service import StreamSeqGuardService


class ClinicLedgerAuditService:
    """Verifies slot conservation, zero ghost postings, and exports atomic JSON snapshots."""

    def __init__(
        self,
        db: SlotWalDatabase,
        gen_switcher: SlotGenerationSwitcherService,
        stream_guard: StreamSeqGuardService | None = None,
    ) -> None:
        self.db = db
        self.gen_switcher = gen_switcher
        self.stream_guard = stream_guard

    def run_audit(self, generation_id: str | None = None) -> LedgerAuditReport:
        """Execute full conservation, ghost-slot, overlap, and lineage audit."""
        pointer = self.gen_switcher.get_active_pointer()
        target_gen_id = generation_id or pointer.generation_id
        all_gens = self.gen_switcher.list_generations()
        gens_by_id = {rec.generation_id: rec for rec in all_gens}
        target_rec = self.gen_switcher.get_generation(target_gen_id)

        findings: list[AuditFinding] = []
        lineage_chain, lineage_err = trace_generation_lineage(gens_by_id, target_gen_id)
        if lineage_err is not None:
            findings.append(lineage_err)

        with self.db.read_conn() as conn:
            conservation, cons_findings = compute_conservation_summary(conn, target_rec)
            findings.extend(cons_findings)
            ghost_slots = detect_ghost_postings(conn, target_gen_id)
            if ghost_slots:
                findings.append(
                    AuditFinding(
                        check_code="GHOST_POSTING_DETECTED",
                        severity="ERROR",
                        message=f"Found {len(ghost_slots)} non-active or full slots in shard postings",
                        affected_ids=tuple(ghost_slots),
                    )
                )
            zombie_rows = detect_zombie_revivals(conn, target_gen_id)
            zombie_slots = tuple(row[0] for row in zombie_rows)
            if zombie_rows:
                findings.append(
                    AuditFinding(
                        check_code="ZOMBIE_SLOT_REVIVED",
                        severity="ERROR",
                        message=(
                            "Found active slots resurrected at or below their terminal "
                            f"sequence watermark: {list(zombie_slots)}"
                        ),
                        affected_ids=zombie_slots,
                    )
                )
            terminal_watermark_count = count_terminal_watermarks(conn)
            stream_high_watermark_count = count_stream_high_watermarks(conn)
            overlaps = detect_active_overlaps(conn, target_gen_id)
            if overlaps:
                findings.append(
                    AuditFinding(
                        check_code="ACTIVE_INTERVAL_OVERLAP",
                        severity="ERROR",
                        message=f"Detected {len(overlaps)} overlapping active device slot pairs",
                        affected_ids=tuple(f"{a}<->{b}" for a, b in overlaps),
                    )
                )
            digest_ok = verify_generation_digest(conn, target_rec)
            if not digest_ok:
                findings.append(
                    AuditFinding(
                        check_code="GENERATION_DIGEST_MISMATCH",
                        severity="ERROR",
                        message=f"Persisted shard digests do not match generation {target_gen_id}",
                        affected_ids=(target_gen_id,),
                    )
                )

        journal = self.db.journal_mode()
        passed = not any(item.severity == "ERROR" for item in findings)
        audited_at = utc_now_iso()
        digest_body = {
            "generation_id": target_gen_id,
            "pointer_epoch": pointer.pointer_epoch,
            "lineage_chain": lineage_chain,
            "conservation": conservation.to_dict(),
            "ghost_slot_ids": ghost_slots,
            "zombie_slot_ids": list(zombie_slots),
            "terminal_watermark_count": terminal_watermark_count,
            "stream_high_watermark_count": stream_high_watermark_count,
            "overlap_pairs": overlaps,
            "digest_verified": digest_ok,
            "passed": passed,
        }
        return LedgerAuditReport(
            generation_id=target_gen_id,
            pointer_epoch=pointer.pointer_epoch,
            journal_mode=journal,
            lineage_chain=tuple(lineage_chain),
            conservation=conservation,
            ghost_slot_ids=tuple(ghost_slots),
            overlap_pairs=tuple(overlaps),
            digest_verified=digest_ok,
            passed=passed,
            findings=tuple(findings),
            report_digest=stable_sha256(digest_body),
            audited_at=audited_at,
            zombie_slot_ids=zombie_slots,
            terminal_watermark_count=terminal_watermark_count,
            stream_high_watermark_count=stream_high_watermark_count,
        )

    def export_release_snapshot(
        self,
        output_path: str | Path,
        generation_id: str | None = None,
    ) -> SnapshotExportReceipt:
        """Audit the target generation and atomically write a signed JSON release snapshot."""
        report = self.run_audit(generation_id=generation_id)
        with self.db.read_conn() as conn:
            payload = collect_snapshot_payload(
                conn=conn,
                generation_id=report.generation_id,
                audit_dict=report.to_dict(),
            )
        snapshot_digest = stable_sha256(payload)
        payload["snapshot_digest"] = snapshot_digest
        dest = atomic_write_json(output_path, payload)
        bytes_written = dest.stat().st_size
        exported_at = utc_now_iso()

        with self.db.write_tx() as conn:
            self.db.record_audit_event(
                conn=conn,
                generation_id=report.generation_id,
                event_type="EXPORT_RELEASE_SNAPSHOT",
                actor="clinic-ledger-audit",
                payload={
                    "output_path": str(dest),
                    "snapshot_digest": snapshot_digest,
                    "bytes_written": bytes_written,
                    "audit_passed": report.passed,
                },
            )

        return SnapshotExportReceipt(
            output_path=str(dest),
            generation_id=report.generation_id,
            pointer_epoch=report.pointer_epoch,
            snapshot_digest=snapshot_digest,
            bytes_written=bytes_written,
            exported_at=exported_at,
        )
