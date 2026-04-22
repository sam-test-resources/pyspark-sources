from __future__ import annotations

import logging

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


def ensure_database(database: str) -> None:
    """Create a Glue database if it does not already exist."""
    glue = boto3.client("glue")
    try:
        glue.create_database(DatabaseInput={"Name": database})
        logger.info("Created Glue database: %s", database)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "AlreadyExistsException":
            logger.debug("Glue database already exists: %s", database)
        else:
            raise


def register_partition(
    database: str,
    table: str,
    s3_location: str,
    partition_values: dict[str, str],
) -> None:
    """Register a partition in the Glue Data Catalog, ignoring duplicates."""
    glue = boto3.client("glue")
    # Retrieve the table's StorageDescriptor to use as a template so the
    # partition inherits the correct SerDe/format settings.
    table_meta = glue.get_table(DatabaseName=database, Name=table)
    sd = table_meta["Table"]["StorageDescriptor"].copy()
    sd["Location"] = s3_location

    try:
        glue.create_partition(
            DatabaseName=database,
            TableName=table,
            PartitionInput={
                "Values": list(partition_values.values()),
                "StorageDescriptor": sd,
            },
        )
        logger.info(
            "Registered partition %s on %s.%s at %s",
            partition_values,
            database,
            table,
            s3_location,
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "AlreadyExistsException":
            logger.debug(
                "Partition %s already exists on %s.%s",
                partition_values,
                database,
                table,
            )
        else:
            raise
