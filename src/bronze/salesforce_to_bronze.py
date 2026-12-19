
import logging
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, lit


logger = logging.getLogger(__name__)


# Unity Catalog configuration
CATALOG_NAME = "adb_de_project_dev"
BRONZE_SCHEMA = "bronze"

# Salesforce object to Bronze table mapping
SALESFORCE_OBJECTS = {
    "Account": "salesforce_account",
    "Contact": "salesforce_contact",
    "Opportunity": "salesforce_opportunity"
}


def read_raw_json(
    spark: SparkSession,
    raw_path: str
) -> DataFrame:
    """
    Read original Salesforce JSON Lines files from ADLS Gen2.
    """

    logger.info("Reading Raw data from ADLS Gen2")

    raw_df = spark.read.json(raw_path)

    if not raw_df.columns:
        raise ValueError(f"No columns found at Raw path: {raw_path}")

    return raw_df


def add_bronze_metadata(
    df: DataFrame,
    object_name: str,
    raw_run_id: str
) -> DataFrame:
    """
    Add technical ingestion metadata without changing
    the original Salesforce business fields.
    """

    return (
        df
        .withColumn("_source_system", lit("Salesforce"))
        .withColumn("_source_object", lit(object_name))
        .withColumn("_raw_run_id", lit(raw_run_id))
        .withColumn("_ingestion_timestamp", current_timestamp())
    )


def write_bronze_delta(
    df: DataFrame,
    table_name: str
) -> None:
    """
    Append records to a Unity Catalog managed Delta table.
    """

    full_table_name = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"
    )

    (
        df.write
        .format("delta")
        .mode("append")
        .saveAsTable(full_table_name)
    )

    logger.info(
        "Bronze Delta write completed: %s",
        full_table_name
    )


def process_salesforce_object(
    spark: SparkSession,
    object_name: str,
    raw_path: str,
    raw_run_id: str
) -> dict[str, Any]:
    """
    Process one Salesforce object from Raw to Bronze.
    """

    if object_name not in SALESFORCE_OBJECTS:
        raise ValueError(
            f"Unsupported Salesforce object: {object_name}"
        )

    logger.info("Starting Bronze processing for %s", object_name)

    # Step 1: Read original JSON records
    raw_df = read_raw_json(
        spark=spark,
        raw_path=raw_path
    )

    source_count = raw_df.count()

    if source_count == 0:
        raise ValueError(
            f"No records found for {object_name}"
        )

    # Step 2: Add technical metadata
    bronze_df = add_bronze_metadata(
        df=raw_df,
        object_name=object_name,
        raw_run_id=raw_run_id
    )

    # Step 3: Write to Bronze Delta table
    table_name = SALESFORCE_OBJECTS[object_name]

    write_bronze_delta(
        df=bronze_df,
        table_name=table_name
    )

    # Step 4: Validate the written records for this run
    full_table_name = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"
    )

    written_count = (
        spark.table(full_table_name)
        .filter(f"_raw_run_id = '{raw_run_id}'")
        .count()
    )

    if written_count != source_count:
        raise RuntimeError(
            f"Bronze validation failed for {object_name}. "
            f"Source: {source_count}, Written: {written_count}"
        )

    logger.info(
        "%s Bronze processing completed. Records: %s",
        object_name,
        written_count
    )

    return {
        "object_name": object_name,
        "table_name": full_table_name,
        "source_count": source_count,
        "written_count": written_count,
        "status": "SUCCESS"
    }


def run_salesforce_bronze_pipeline(
    spark: SparkSession,
    raw_base_path: str,
    raw_run_id: str
) -> dict[str, Any]:
    """
    Execute Raw-to-Bronze processing for all Salesforce objects.
    """

    logger.info("Salesforce Bronze pipeline started")

    ingestion_date = raw_run_id[:8]

    results = {}

    for object_name in SALESFORCE_OBJECTS:

        raw_path = (
            f"{raw_base_path.rstrip('/')}/{object_name}/"
            f"ingestion_date={ingestion_date}/"
            f"run_id={raw_run_id}"
        )

        result = process_salesforce_object(
            spark=spark,
            object_name=object_name,
            raw_path=raw_path,
            raw_run_id=raw_run_id
        )

        results[object_name] = result

    total_records = sum(
        item["written_count"]
        for item in results.values()
    )

    logger.info(
        "Salesforce Bronze pipeline completed. Total: %s",
        total_records
    )

    return {
        "raw_run_id": raw_run_id,
        "total_records": total_records,
        "objects": results,
        "status": "SUCCESS"
    }
