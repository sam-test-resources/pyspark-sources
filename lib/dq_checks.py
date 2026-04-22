from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from lib.config import JobConfig

logger = logging.getLogger(__name__)


@dataclass
class DQResult:
    """Aggregated outcome of all data quality checks for one run."""

    job_name: str
    checks: list[dict] = field(default_factory=list)
    overall: str = "PASS"

    def _record(self, name: str, status: str, detail: str) -> None:
        self.checks.append({"name": name, "status": status, "detail": detail})
        # Escalate overall status: PASS -> WARN -> FAIL, never downgrade.
        if status == "FAIL" and self.overall != "FAIL":
            self.overall = "FAIL"
        elif status == "WARN" and self.overall == "PASS":
            self.overall = "WARN"

    def summary(self) -> str:
        """Return a human-readable summary string."""
        lines = [f"DQ [{self.overall}] job={self.job_name}"]
        for c in self.checks:
            lines.append(f"  {c['status']:4s}  {c['name']}: {c['detail']}")
        return "\n".join(lines)


class DataQualityChecker:
    """Chainable DQ checker; call .run() to materialise all checks."""

    def __init__(self, df: DataFrame, *, job_name: str, cfg: JobConfig) -> None:
        self._df = df
        self._job_name = job_name
        self._cfg = cfg
        # Each item is a zero-arg callable that appends to a DQResult.
        self._checks: list[Callable[[DQResult], None]] = []

    # -- fluent builder methods -----------------------------------------------

    def expect_row_count(
        self, min_rows: int, max_rows: int | None = None
    ) -> DataQualityChecker:
        """Fail if row count falls outside [min_rows, max_rows]."""
        def _check(result: DQResult) -> None:
            count = self._df.count()
            if count < min_rows:
                result._record(
                    "row_count",
                    "FAIL",
                    f"count={count} < min={min_rows}",
                )
            elif max_rows is not None and count > max_rows:
                result._record(
                    "row_count",
                    "FAIL",
                    f"count={count} > max={max_rows}",
                )
            else:
                result._record("row_count", "PASS", f"count={count}")

        self._checks.append(_check)
        return self

    def expect_no_nulls(self, columns: list[str]) -> DataQualityChecker:
        """Fail if any of the specified columns contain NULL values."""
        def _check(result: DQResult) -> None:
            null_counts = self._df.select(
                [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns]
            ).collect()[0].asDict()
            failed = {c: n for c, n in null_counts.items() if n > 0}
            if failed:
                result._record(
                    "no_nulls",
                    "FAIL",
                    f"null counts: {failed}",
                )
            else:
                result._record("no_nulls", "PASS", f"checked {columns}")

        self._checks.append(_check)
        return self

    def expect_unique(
        self, columns: list[str], warn_only: bool = False
    ) -> DataQualityChecker:
        """Check that the combination of columns is unique across all rows."""
        def _check(result: DQResult) -> None:
            total = self._df.count()
            distinct = self._df.select(*columns).distinct().count()
            dupes = total - distinct
            if dupes > 0:
                status = "WARN" if warn_only else "FAIL"
                result._record(
                    "unique",
                    status,
                    f"{dupes} duplicate rows on {columns}",
                )
            else:
                result._record("unique", "PASS", f"columns {columns} are unique")

        self._checks.append(_check)
        return self

    def expect_freshness(
        self, date_col: str, max_lag_hours: int
    ) -> DataQualityChecker:
        """Fail if the maximum value of date_col is older than max_lag_hours."""
        def _check(result: DQResult) -> None:
            row = self._df.agg(F.max(F.col(date_col)).alias("latest")).collect()[0]
            latest = row["latest"]
            if latest is None:
                result._record("freshness", "FAIL", f"{date_col} has no non-null values")
                return
            # Convert to UTC-aware datetime for comparison.
            if hasattr(latest, "tzinfo") and latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            now = datetime.now(tz=timezone.utc)
            lag_hours = (now - latest).total_seconds() / 3600
            if lag_hours > max_lag_hours:
                result._record(
                    "freshness",
                    "FAIL",
                    f"latest {date_col}={latest.isoformat()}, lag={lag_hours:.1f}h > {max_lag_hours}h",
                )
            else:
                result._record(
                    "freshness",
                    "PASS",
                    f"lag={lag_hours:.1f}h <= {max_lag_hours}h",
                )

        self._checks.append(_check)
        return self

    # -- execution ------------------------------------------------------------

    def run(self) -> DQResult:
        """Execute all registered checks; raise ValueError on FAIL."""
        result = DQResult(job_name=self._job_name)
        for check_fn in self._checks:
            check_fn(result)

        for c in result.checks:
            log_fn = logger.warning if c["status"] != "PASS" else logger.info
            log_fn(
                "DQ check %s=%s: %s",
                c["name"],
                c["status"],
                c["detail"],
            )

        if result.overall == "FAIL":
            raise ValueError(f"Data quality FAILED:\n{result.summary()}")

        return result
