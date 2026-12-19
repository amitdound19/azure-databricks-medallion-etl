
import argparse
import logging
import sys
from pathlib import Path
from typing import Any

from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_timestamp
)
from delta.tables import DeltaTable


# ---------------------------------------------------------
# PROJECT PATH - SERVERLESS COMPATIBLE
# ---------------------------------------------------------

def find_project_root() -> Path:
    """
    Find the repository root without depending on __file__.

    Supports local execution and Databricks Serverless
    spark_python_task execution.
    """

    candidates = []

    # 1. Use __file__ when available.
    script_file = globals().get("__file__")

    if script_file:
        try:
            candidates.append(Path(script_file).resolve())
        except (OSError, RuntimeError):
            pass

    # 2. Check the script argument.
    if sys.argv and sys.argv[0]:
        try:
            candidates.append(Path(sys.argv[0]).resolve())
        except (OSError, RuntimeError):
            pass

    # 3. Check the current working directory.
    try:
        candidates.append(Path.cwd().resolve())
    except (OSError, RuntimeError):
        pass

    # 4. Check Python import paths.
    for entry in sys.path:
        if entry:
            try:
                candidates.append(Path(entry).resolve())
            except (OSError, RuntimeError):
                continue

    # Search each candidate and its parent directories.
    checked_paths = set()

    for candidate in candidates:

        search_path = (
            candidate if candidate.is_dir()
            else candidate.parent
        )

        for possible_root in (
            search_path,
            *search_path.parents
        ):

            if possible_root in checked_paths:
                continue

            checked_paths.add(possible_root)

            ingestion_file = (
                possible_root
                / "src"
                / "ingestion"
                / "salesforce_raw_ingestion.py"
            )

            if ingestion_file.is_file():
                return possible_root

    raise RuntimeError(
        "Unable to locate the project root. "
        "Expected src/ingestion/salesforce_raw_ingestion.py "
        "in the project directory or its parent directories."
    )


PROJECT_ROOT = find_project_root()

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


# ---------------------------------------------------------
# DATABRICKS RUNTIME
# ---------------------------------------------------------

from databricks.sdk.runtime import spark, dbutils


# ---------------------------------------------------------
# PROJECT MODULES
# ---------------------------------------------------------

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

logger = logging.getLogger("salesforce_incremental_pipeline")

logger.info("Project root detected: %s", PROJECT_ROOT)


# ---------------------------------------------------------
# VALIDATE PIPELINE RESULT
# ---------------------------------------------------------

def validate_pipeline_result(
    result: dict[str, Any],
    stage_name: str
) -> None:

    if not isinstance(result, dict):
        raise RuntimeError(
            f"{stage_name} returned an invalid result."
        )

    if result.get("status") != "SUCCESS":
        raise RuntimeError(
            f"{stage_name} did not complete successfully. "
            f"Status: {result.get('status', 'MISSING')}"
        )

    logger.info("%s validation successful.", stage_name)


# ---------------------------------------------------------
# VALIDATE RAW INGESTION RESULT
# ---------------------------------------------------------

def validate_raw_result(
    raw_result: dict[str, Any]
) -> None:

    if not isinstance(raw_result, dict):
        raise RuntimeError(
            "Raw ingestion returned an invalid result."
        )

    required_keys = {
        "run_id",
        "objects",
        "total_records"
    }

    if not required_keys.issubset(raw_result.keys()):
        raise RuntimeError(
            "Raw ingestion returned an incomplete result. "
            "Watermark not updated."
        )

    if not isinstance(raw_result["objects"], dict):
        raise RuntimeError(
            "Raw ingestion returned invalid object details. "
            "Watermark not updated."
        )

    for object_name, details in raw_result["objects"].items():

        if not isinstance(details, dict):
            raise RuntimeError(
                f"Invalid ingestion result for {object_name}."
            )

        if details.get("status") not in {"SUCCESS", "SKIPPED"}:
            raise RuntimeError(
                f"Raw ingestion failed for {object_name}. "
                "Watermark not updated."
            )

    logger.info(
        "Raw ingestion result validation successful."
    )


# ---------------------------------------------------------
# WATERMARK UPDATE
# ---------------------------------------------------------

def update_salesforce_watermarks(
    spark: Any,
    raw_result: dict[str, Any]
) -> None:

    logger.info("Starting watermark update.")

    watermark_records = []

    for object_name, details in raw_result["objects"].items():

        if (
            details.get("status") == "SUCCESS"
            and details.get("record_count", 0) > 0
        ):

            max_timestamp = details.get(
                "max_systemmodstamp"
            )

            if not max_timestamp:
                raise ValueError(
                    f"Missing SystemModstamp for {object_name}."
                )

            watermark_records.append(
                (
                    "Salesforce",
                    object_name,
                    max_timestamp,
                    raw_result["run_id"]
                )
            )

    if not watermark_records:
        logger.info(
            "No new Salesforce records. "
            "Existing watermarks remain unchanged."
        )
        return

    logger.info(
        "Preparing watermark updates for %s objects.",
        len(watermark_records)
    )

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

    if invalid_count > 0:
        raise ValueError(
            "Invalid watermark timestamp detected."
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

    logger.info(
        "Watermark update completed successfully."
    )


# ---------------------------------------------------------
# MAIN PIPELINE
# ---------------------------------------------------------

def run_pipeline(environment: str) -> None:

    if environment != "dev":
        raise ValueError(
            "Only dev environment is configured. "
            "Production configuration is not available yet."
        )

    logger.info("=" * 60)
    logger.info("SALESFORCE INCREMENTAL PIPELINE STARTED")
    logger.info("Environment: %s", environment)
    logger.info("Catalog: %s", CATALOG_NAME)
    logger.info("Project root: %s", PROJECT_ROOT)
    logger.info("=" * 60)

    # -----------------------------------------------------
    # STEP 1: RAW INGESTION
    # -----------------------------------------------------

    logger.info("STEP 1: Starting Salesforce Raw ingestion.")

    raw_result = run_salesforce_raw_ingestion(
        spark=spark,
        dbutils=dbutils,
        login_url=LOGIN_URL,
        raw_base_path=RAW_BASE_PATH
    )

    validate_raw_result(raw_result)

    logger.info(
        "Raw ingestion successful. Run ID: %s",
        raw_result.get("run_id")
    )

    logger.info(
        "Raw records extracted: %s",
        raw_result.get("total_records")
    )

    # -----------------------------------------------------
    # STEP 2: BRONZE
    # -----------------------------------------------------

    logger.info("STEP 2: Starting Bronze processing.")

    bronze_result = run_salesforce_bronze_pipeline(
        spark=spark,
        raw_base_path=RAW_BASE_PATH,
        raw_run_id=raw_result["run_id"],
        ingestion_result=raw_result
    )

    validate_pipeline_result(
        bronze_result,
        "Bronze pipeline"
    )

    logger.info(
        "Bronze processing completed. Records: %s",
        bronze_result.get("total_records")
    )

    # -----------------------------------------------------
    # STEP 3: SILVER
    # -----------------------------------------------------

    logger.info("STEP 3: Starting Silver processing.")

    silver_result = run_salesforce_silver_pipeline(
        spark=spark
    )

    validate_pipeline_result(
        silver_result,
        "Silver pipeline"
    )

    logger.info(
        "Silver processing completed. Records: %s",
        silver_result.get("total_silver_records")
    )

    # -----------------------------------------------------
    # STEP 4: GOLD
    # -----------------------------------------------------

    logger.info("STEP 4: Starting Gold processing.")

    logger.info("Creating Account SCD Type 2 dimension.")

    create_dim_account_scd2(spark)
    validate_dim_account_scd2(spark)

    logger.info("Account dimension completed.")

    logger.info("Creating Contact dimension.")

    create_dim_contact(spark)
    validate_dim_contact(spark)

    logger.info("Contact dimension completed.")

    logger.info("Creating Opportunity fact table.")

    create_fact_opportunity(spark)
    validate_fact_opportunity(spark)

    logger.info("Opportunity fact completed.")

    logger.info("Creating Sales aggregation.")

    create_sales_aggregation(spark)
    validate_sales_aggregation(spark)

    logger.info(
        "Gold processing completed successfully."
    )

    # -----------------------------------------------------
    # STEP 5: WATERMARK
    # -----------------------------------------------------

    logger.info(
        "STEP 5: Updating Salesforce watermarks."
    )

    update_salesforce_watermarks(
        spark=spark,
        raw_result=raw_result
    )

    # -----------------------------------------------------
    # COMPLETED
    # -----------------------------------------------------

    logger.info("=" * 60)
    logger.info("SALESFORCE INCREMENTAL PIPELINE COMPLETED")
    logger.info("Environment: %s", environment)
    logger.info("Run ID: %s", raw_result.get("run_id"))
    logger.info("=" * 60)


# ---------------------------------------------------------
# ENTRY POINT
# ---------------------------------------------------------

def main() -> None:

    parser = argparse.ArgumentParser(
        description="Salesforce Incremental Medallion ETL"
    )

    parser.add_argument(
        "--environment",
        required=True,
        choices=["dev", "prod"]
    )

    args = parser.parse_args()

    try:
        run_pipeline(args.environment)

    except Exception:
        logger.exception(
            "SALESFORCE PIPELINE EXECUTION FAILED"
        )
        raise


if __name__ == "__main__":
    main()
