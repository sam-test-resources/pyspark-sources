from __future__ import annotations

import os
import uuid
from dataclasses import dataclass


@dataclass(frozen=True)
class JobConfig:
    """Immutable runtime configuration for a NNN Spark job."""

    env: str
    run_date: str
    run_id: str
    s3_bucket: str
    glue_db_prefix: str
    checkpoint_dir: str
    alerts_enabled: bool


def load_config(run_date: str | None = None, env: str | None = None) -> JobConfig:
    """Build a JobConfig from env vars with optional caller overrides."""
    resolved_env = env or os.environ.get("NNN_ENV", "prod")

    resolved_run_date = (
        run_date
        or os.environ.get("NNN_RUN_DATE")
    )
    if not resolved_run_date:
        raise ValueError(
            "run_date must be provided via argument or NNN_RUN_DATE env var"
        )

    run_id = str(uuid.uuid4())

    s3_bucket = f"nnn-data-lake-{resolved_env}"
    glue_db_prefix = "nnn"
    checkpoint_dir = f"s3://{s3_bucket}/_checkpoints"

    alerts_enabled = resolved_env == "prod" or os.environ.get(
        "NNN_ALERTS_ENABLED", ""
    ).lower() == "true"

    return JobConfig(
        env=resolved_env,
        run_date=resolved_run_date,
        run_id=run_id,
        s3_bucket=s3_bucket,
        glue_db_prefix=glue_db_prefix,
        checkpoint_dir=checkpoint_dir,
        alerts_enabled=alerts_enabled,
    )
