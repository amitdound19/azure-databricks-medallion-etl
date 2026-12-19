
import argparse
import logging
import sys
from pathlib import Path
from typing import Any

from pyspark.sql.functions import col, current_timestamp, to_timestamp
from delta.tables import DeltaTable

# Make the repository root available for project imports.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.salesforce_raw_ingestion import (
    run_salesforce_raw_ingestion
)
from src.bronze.salesforce_to_bronze import (
    run_salesforce_bronze_pipeline
)
from src.silver.salesforce_to_silver import (
    run_salesforce_silver_pipeline
)
from src.gold.salesforce_to_gold import (
    create_dim_account_scd2,
    validate_dim_account_scd2,
    create_dim_contact,
    validate_dim_contact,
    create_fact_opportunity,
    validate_fact_opportunity,
    create_sales_aggregation,
    validate_sales_aggregation
)

# Databricks runtime provides these in a Databricks Python task.
from databricks.sdk.runtime import spark, dbutils


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

CATALOG_NAME = "adb_de_project_dev"

LOGIN_URL = (
    "https://orgfarm-79911b246b-dev-ed."
    "develop.my.salesforce.com"
)

RAW_BASE_PATH = (
    "abfss://de-project@stdeprojectamitdev.dfs.core.windows.net/"
    "raw/rest_api"
)

WATERMARK_TABLE = (
    f"{CATALOG_NAME}.metadata.ingestion_watermark"
)


# ---------------------------------------------------------
# LOGGING
# ---------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s"
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# WATERMARK UPDATE
# ---------------------------------------------------------

def update_salesforce_watermarks(
    spark: Any,
    raw_result: dict[str, Any]
) -> None:
    """
    Advance watermarks only for objects with successfully
    extracted records, after all pipeline layers succeed.
    """

    watermark_records = []

    for object_name, details in raw_result["objects"].items():

        if (
            details["status"] == "SUCCESS"
            and details["record_count"] > 0
        ):
            max_timestamp = details.get(
                "max_systemmodstamp"
            )

            if not max_timestamp:
                raise ValueError(
                    f"Missing SystemModstamp for {object_name}"
                )

            watermark_records.append((
                "Salesforce",
                object_name,
                max_timestamp,
                raw_result["run_id"]
            ))

    if not watermark_records:
        logger.info(
            "No new Salesforce records. Watermarks unchanged."
        )
        return

    source_df = spark.createDataFrame(
        watermark_records,
        [
            "source_name",
            "object_name",
            "last_successful_systemmodstamp",
            "last_successful_run_id"
        ]
    )

    source_df = (
        source_df
        .withColumn(
            "last_successful_systemmodstamp",
            to_timestamp(
                col("last_successful_systemmodstamp")
            )
        )
        .withColumn(
            "updated_timestamp",
            current_timestamp()
        )
    )

    invalid_count = source_df.filter(
        col("last_successful_systemmodstamp").isNull()
    ).count()

    if invalid_count:
        raise ValueError(
            "Invalid watermark timestamp found."
        )

    target = DeltaTable.forName(
        spark,
        WATERMARK_TABLE
    )

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            """
            target.source_name = source.source_name
            AND target.object_name = source.object_name
            """
        )
        .whenMatchedUpdate(
            condition="""
            source.last_successful_systemmodstamp >
            target.last_successful_systemmodstamp
            """,
            set={
                "last_successful_systemmodstamp":
                    "source.last_successful_systemmodstamp",
                "last_successful_run_id":
                    "source.last_successful_run_id",
                "updated_timestamp":
                    "source.updated_timestamp"
            }
        )
        .whenNotMatchedInsert(
            values={
                "source_name": "source.source_name",
                "object_name": "source.object_name",
                "last_successful_systemmodstamp":
                    "source.last_successful_systemmodstamp",
                "last_successful_run_id":
                    "source.last_successful_run_id",
                "updated_timestamp":
                    "source.updated_timestamp"
            }
        )
        .execute()
    )

    logger.info("Salesforce watermarks updated successfully.")


# ---------------------------------------------------------
# MAIN PIPELINE
# ---------------------------------------------------------

def run_pipeline(environment: str) -> None:
    """
    Execute the complete Salesforce incremental pipeline.

    Sequence:
    Raw -> Bronze -> Silver -> Gold -> Watermark
    """

    if environment != "dev":
        raise ValueError(
            "Only the dev environment is configured currently. "
            "Configure production settings before running prod."
        )

    logger.info(
        "Salesforce incremental pipeline started. Environment: %s",
        environment
    )

    # STEP 1: Salesforce -> Raw
    logger.info("STEP 1: Starting Raw ingestion.")

    raw_result = run_salesforce_raw_ingestion(
        spark=spark,
        dbutils=dbutils,
        login_url=LOGIN_URL,
        raw_base_path=RAW_BASE_PATH
    )

    logger.info(
        "Raw ingestion completed. Run ID: %s, Records: %s",
        raw_result["run_id"],
        raw_result["total_records"]
    )

    # STEP 2: Raw -> Bronze
    logger.info("STEP 2: Starting Bronze processing.")

    bronze_result = run_salesforce_bronze_pipeline(
        spark=spark,
        raw_base_path=RAW_BASE_PATH,
        raw_run_id=raw_result["run_id"],
        ingestion_result=raw_result
    )

    if bronze_result["status"] != "SUCCESS":
        raise RuntimeError(
            "Bronze pipeline failed. Watermark not updated."
        )

    logger.info(
        "Bronze processing completed. Records: %s",
        bronze_result["total_records"]
    )

    # STEP 3: Bronze -> Silver
    logger.info("STEP 3: Starting Silver processing.")

    silver_result = run_salesforce_silver_pipeline(
        spark=spark
    )

    if silver_result["status"] != "SUCCESS":
        raise RuntimeError(
            "Silver pipeline failed. Watermark not updated."
        )

    logger.info(
        "Silver processing completed. Records: %s",
        silver_result["total_silver_records"]
    )

    # STEP 4: Silver -> Gold
    logger.info("STEP 4: Starting Gold processing.")

    create_dim_account_scd2(spark)
    validate_dim_account_scd2(spark)

    create_dim_contact(spark)
    validate_dim_contact(spark)

    create_fact_opportunity(spark)
    validate_fact_opportunity(spark)

    create_sales_aggregation(spark)
    validate_sales_aggregation(spark)

    logger.info("Gold processing completed successfully.")

    # STEP 5: Update watermarks only after all layers succeed.
    logger.info("STEP 5: Updating Salesforce watermarks.")

    update_salesforce_watermarks(
        spark=spark,
        raw_result=raw_result
    )

    logger.info(
        "Salesforce incremental pipeline completed successfully."
    )


# ---------------------------------------------------------
# ENTRY POINT
# ---------------------------------------------------------

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Salesforce Incremental Medallion ETL"
    )

    parser.add_argument(
        "--environment",
        required=True,
        choices=["dev", "prod"]
    )

    args = parser.parse_args()

    run_pipeline(
        environment=args.environment
    )
