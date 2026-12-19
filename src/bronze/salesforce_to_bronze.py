
import logging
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

    logger.info("Reading Raw data from ADLS Gen2: %s", raw_path)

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

    logger.info(
        "Starting Bronze processing for %s",
        object_name
    )

    # Step 1: Read original JSON records
    raw_df = read_raw_json(
        spark=spark,
        raw_path=raw_path
    )

    source_count = raw_df.count()

    if source_count == 0:
        logger.info(
            "No new records found for %s. Skipping Bronze write.",
            object_name
        )

        return {
            "object_name": object_name,
            "table_name": (
                f"{CATALOG_NAME}.{BRONZE_SCHEMA}."
                f"{SALESFORCE_OBJECTS[object_name]}"
            ),
            "source_count": 0,
            "written_count": 0,
            "status": "SKIPPED"
        }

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

    # Step 4: Validate records written for this run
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
    raw_run_id: str,
    ingestion_result: dict[str, Any]
) -> dict[str, Any]:
    """
    Execute Raw-to-Bronze processing only for Salesforce
    objects successfully written by the Raw ingestion pipeline.
    """

    logger.info("Salesforce Bronze pipeline started")

    if not ingestion_result:
        raise ValueError(
            "Raw ingestion result is required for Bronze processing."
        )

    raw_objects = ingestion_result.get("objects", {})

    results = {}

    ingestion_date = raw_run_id[:8]

    for object_name in SALESFORCE_OBJECTS:

        raw_object_result = raw_objects.get(object_name)

        # Skip objects that were not successfully written to Raw
        if (
            not raw_object_result
            or raw_object_result.get("status") != "SUCCESS"
            or raw_object_result.get("record_count", 0) == 0
        ):
            logger.info(
                "Skipping %s because no new Raw records were written.",
                object_name
            )

            results[object_name] = {
                "object_name": object_name,
                "source_count": 0,
                "written_count": 0,
                "status": "SKIPPED"
            }

            continue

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

    failed_objects = [
        name
        for name, item in results.items()
        if item["status"] != "SUCCESS"
        and item["status"] != "SKIPPED"
    ]

    pipeline_status = (
        "FAILED" if failed_objects else "SUCCESS"
    )

    logger.info(
        "Salesforce Bronze pipeline completed. Total: %s",
        total_records
    )

    return {
        "raw_run_id": raw_run_id,
        "total_records": total_records,
        "objects": results,
        "status": pipeline_status
    }
