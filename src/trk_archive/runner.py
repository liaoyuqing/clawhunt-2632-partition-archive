"""Orchestration of the monthly raw-event partition retention run."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import psycopg

from . import db
from .alerting import Alert, Alerter, build_alerter
from .archive import ArchiveError, ArchiveResult, build_archive_store
from .config import Settings, shift_months


class RetentionError(RuntimeError):
    """Raised when the run cannot even be planned (connection or schema)."""


class OpsLog:
    """Append-only JSONL operation log; one line per state transition."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)

    def emit(self, event: str, **fields: Any) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "event": event,
            **fields,
        }
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


@dataclass
class PlannedPartition:
    partition: str
    range_start: str
    range_end: str
    rows: int
    month_key: str


@dataclass
class ArchivedPartition:
    partition: str
    key: str
    rows: int
    size_bytes: int
    sha256: str


@dataclass
class RunReport:
    run_id: str
    table: str
    retention_months: int
    now: str
    cutoff: str
    cutoff_month: str
    dry_run: bool
    archive_enabled: bool
    archive_backend: str
    status: str = "unknown"
    planned: list[PlannedPartition] = field(default_factory=list)
    skipped: list[dict[str, str]] = field(default_factory=list)
    archived: list[ArchivedPartition] = field(default_factory=list)
    dropped: list[str] = field(default_factory=list)
    partitions_found: int = 0
    retained: int = 0
    error: str | None = None
    started_at: str = ""
    finished_at: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "dry_run": self.dry_run,
            "table": self.table,
            "retention_months": self.retention_months,
            "now": self.now,
            "cutoff": self.cutoff,
            "cutoff_month": self.cutoff_month,
            "archive_enabled": self.archive_enabled,
            "archive_backend": self.archive_backend,
            "partitions_found": self.partitions_found,
            "retained": self.retained,
            "expired": [p.__dict__ for p in self.planned],
            "skipped": self.skipped,
            "archived": [a.__dict__ for a in self.archived],
            "dropped": self.dropped,
            "error": self.error,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }

    def to_text(self) -> str:
        lines = [
            f"run_id={self.run_id} status={self.status} table={self.table}",
            (
                f"retention_months={self.retention_months} now={self.now} "
                f"cutoff={self.cutoff} cutoff_month={self.cutoff_month} "
                f"archive={'enabled:' + self.archive_backend if self.archive_enabled else 'disabled'}"
            ),
            (
                f"partitions_found={self.partitions_found} expired={len(self.planned)} "
                f"retained={self.retained}"
            ),
        ]
        if self.dry_run:
            lines.append("[dry-run] no partition will be detached, exported or dropped")
        for item in self.planned:
            lines.append(
                f"  plan {item.partition} {item.range_start}..{item.range_end} rows={item.rows}"
            )
        for item in self.archived:
            lines.append(
                f"  archived {item.partition} key={item.key} rows={item.rows} "
                f"bytes={item.size_bytes} sha256={item.sha256}"
            )
        for name in self.dropped:
            lines.append(f"  dropped {name}")
        for item in self.skipped:
            lines.append(f"  skipped {item['partition']} reason={item['reason']}")
        if self.error:
            lines.append(f"error: {self.error}")
        return "\n".join(lines)


def _expired(partitions: list[db.Partition], cutoff_month: date) -> list[db.Partition]:
    expired = [
        p
        for p in partitions
        if p.range_end is not None and p.range_end <= cutoff_month
    ]
    return sorted(expired, key=lambda p: (p.range_start or date.min, p.name))


def _skip_reason(p: db.Partition, cutoff_month: date) -> str | None:
    if p.is_default:
        return "DEFAULT partition is never detached or dropped automatically"
    if p.range_start is None or p.range_end is None:
        return "partition bounds are not a plain date range"
    return None


def run_cleanup(
    settings: Settings,
    *,
    archiver: Any | None = None,
    alerter: Alerter | None = None,
    ops_log: OpsLog | None = None,
) -> RunReport:
    """Run one retention pass and return a report (never raises for row failures)."""
    run_id = uuid.uuid4().hex
    started = datetime.now(timezone.utc)
    cutoff_dt = shift_months(settings.now, -settings.retention_months)
    cutoff_month = date(cutoff_dt.year, cutoff_dt.month, 1)
    logger = ops_log or OpsLog(settings.op_log)
    alerter = alerter or build_alerter(settings)
    report = RunReport(
        run_id=run_id,
        table=settings.table,
        retention_months=settings.retention_months,
        now=settings.now.isoformat(),
        cutoff=cutoff_dt.isoformat(),
        cutoff_month=cutoff_month.isoformat(),
        dry_run=settings.dry_run,
        archive_enabled=settings.archive_enabled,
        archive_backend=settings.archive_backend,
        started_at=started.isoformat(),
    )

    try:
        conn = db.connect(settings)
    except psycopg.Error as exc:
        message = f"cannot connect to PostgreSQL: {exc}"
        logger.emit("failed", run_id=run_id, phase="connect", error=message)
        alerter.send(Alert(run_id=run_id, severity="critical", phase="connect", message=message))
        report.status = "failed"
        report.error = message
        report.finished_at = datetime.now(timezone.utc).isoformat()
        return report

    lock_held = False
    try:
        if not db.try_advisory_lock(conn):
            message = "another retention run holds the advisory lock; refusing to continue"
            logger.emit("locked", run_id=run_id, error=message)
            alerter.send(Alert(run_id=run_id, severity="warning", phase="lock", message=message))
            report.status = "locked"
            report.error = message
            return report
        lock_held = True

        if not db.table_exists(conn, settings.table):
            raise RetentionError(f"partitioned table {settings.table} does not exist")
        if not settings.dry_run:
            db.ensure_audit_table(conn)

        partitions = db.list_partitions(conn, settings.table)
        report.partitions_found = len(partitions)
        expired = _expired(partitions, cutoff_month)
        report.retained = len(partitions) - len(expired)
        for p in partitions:
            reason = _skip_reason(p, cutoff_month)
            if reason and p not in expired:
                report.skipped.append({"partition": p.name, "reason": reason})

        planned = []
        for p in expired:
            planned.append(
                PlannedPartition(
                    partition=p.name,
                    range_start=(p.range_start or date.min).isoformat(),
                    range_end=(p.range_end or date.min).isoformat(),
                    rows=db.count_rows(conn, p.name),
                    month_key=p.month_key or "",
                )
            )
        report.planned = planned

        # The operation log is written before any DDL, listing every candidate.
        logger.emit(
            "planned",
            run_id=run_id,
            table=settings.table,
            dry_run=settings.dry_run,
            retention_months=settings.retention_months,
            now=settings.now.isoformat(),
            cutoff=cutoff_dt.isoformat(),
            cutoff_month=cutoff_month.isoformat(),
            archive_enabled=settings.archive_enabled,
            partitions=[p.__dict__ for p in planned],
            skipped=report.skipped,
        )

        if settings.dry_run:
            report.status = "dry_run"
            report.finished_at = datetime.now(timezone.utc).isoformat()
            return report

        try:
            store = archiver if archiver is not None else build_archive_store(settings)
        except Exception as exc:
            message = f"{type(exc).__name__}: {exc}"
            logger.emit("failed", run_id=run_id, phase="archive_setup", error=message)
            alerter.send(
                Alert(
                    run_id=run_id,
                    severity="critical",
                    phase="archive_setup",
                    message=f"archive backend cannot be initialized: {message}",
                )
            )
            report.status = "failed"
            report.error = f"archive_setup: {message}"
            return report

        for p in expired:
            phase = "detach"
            detached = False
            rows = next(item.rows for item in planned if item.partition == p.name)
            try:
                db.record_audit(
                    conn,
                    run_id=run_id,
                    phase="detach",
                    table=settings.table,
                    partition=p.name,
                    status="started",
                    rows_count=rows,
                )
                db.detach_partition(conn, settings.table, p.name)
                detached = True
                logger.emit("detached", run_id=run_id, partition=p.name, rows=rows)

                after = db.count_rows(conn, p.name)
                if after != rows:
                    raise ArchiveError(
                        f"row count changed after DETACH for {p.name}: before={rows} after={after}"
                    )

                if settings.archive_enabled:
                    phase = "archive"
                    result: ArchiveResult = store.store(
                        conn, settings.table, p.name, p.month_key or ""
                    )
                    if result.rows != rows:
                        raise ArchiveError(
                            f"archive row count mismatch for {p.name}: "
                            f"table={rows} archive={result.rows}"
                        )
                    db.record_audit(
                        conn,
                        run_id=run_id,
                        phase="archive",
                        table=settings.table,
                        partition=p.name,
                        status="done",
                        rows_count=rows,
                        archive_key=result.key,
                        archive_rows=result.rows,
                        archive_sha256=result.sha256,
                    )
                    report.archived.append(
                        ArchivedPartition(
                            partition=p.name,
                            key=result.key,
                            rows=result.rows,
                            size_bytes=result.size_bytes,
                            sha256=result.sha256,
                        )
                    )
                    logger.emit(
                        "archived",
                        run_id=run_id,
                        partition=p.name,
                        key=result.key,
                        rows=result.rows,
                        bytes=result.size_bytes,
                        sha256=result.sha256,
                    )
                else:
                    logger.emit(
                        "archive_skipped",
                        run_id=run_id,
                        partition=p.name,
                        reason="TRK_ARCHIVE_ENABLED=false",
                    )

                phase = "drop"
                db.record_audit(
                    conn,
                    run_id=run_id,
                    phase="drop",
                    table=settings.table,
                    partition=p.name,
                    status="started",
                    rows_count=rows,
                )
                db.drop_partition(conn, p.name)
                detached = False
                db.record_audit(
                    conn,
                    run_id=run_id,
                    phase="drop",
                    table=settings.table,
                    partition=p.name,
                    status="done",
                    rows_count=rows,
                )
                logger.emit("dropped", run_id=run_id, partition=p.name, rows=rows)
                report.dropped.append(p.name)
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
                reattached: bool | None = None
                if detached:
                    try:
                        db.attach_partition(conn, settings.table, p)
                        reattached = True
                        logger.emit(
                            "reattached",
                            run_id=run_id,
                            partition=p.name,
                            reason="failure rollback",
                        )
                    except Exception as attach_exc:
                        reattached = False
                        logger.emit(
                            "reattach_failed",
                            run_id=run_id,
                            partition=p.name,
                            error=f"{type(attach_exc).__name__}: {attach_exc}",
                        )
                try:
                    db.record_audit(
                        conn,
                        run_id=run_id,
                        phase=phase,
                        table=settings.table,
                        partition=p.name,
                        status="failed",
                        rows_count=rows,
                        detail=message,
                    )
                except psycopg.Error:
                    pass
                logger.emit(
                    "failed",
                    run_id=run_id,
                    phase=phase,
                    partition=p.name,
                    error=message,
                    reattached=reattached,
                )
                alerter.send(
                    Alert(
                        run_id=run_id,
                        severity="critical",
                        phase=phase,
                        message=f"retention run stopped: {message}",
                        partition=p.name,
                        detail=f"reattached={reattached}",
                    )
                )
                report.status = "failed"
                report.error = f"{phase} {p.name}: {message}"
                return report

        report.status = "success"
        logger.emit(
            "completed",
            run_id=run_id,
            dropped=report.dropped,
            archived=[a.key for a in report.archived],
        )
        return report
    except RetentionError as exc:
        logger.emit("failed", run_id=run_id, phase="plan", error=str(exc))
        alerter.send(
            Alert(run_id=run_id, severity="critical", phase="plan", message=str(exc))
        )
        report.status = "failed"
        report.error = str(exc)
        return report
    except psycopg.Error as exc:
        logger.emit("failed", run_id=run_id, phase="plan", error=str(exc))
        alerter.send(
            Alert(
                run_id=run_id,
                severity="critical",
                phase="plan",
                message=f"database error during planning: {exc}",
            )
        )
        report.status = "failed"
        report.error = f"database error: {exc}"
        return report
    finally:
        if lock_held:
            db.release_advisory_lock(conn)
        try:
            conn.close()
        except Exception:
            pass
        report.finished_at = datetime.now(timezone.utc).isoformat()
