
import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType,
    LongType
)
from delta.tables import DeltaTable


# ---------------------------------------------------------
# PROJECT PATH - SERVERLESS COMPATIBLE
# ---------------------------------------------------------

def find_project_root() -> Path:
    """
    Find the repository root without depending on __file__.
    Supports local execution and Databricks Serverless.
    """

    candidates = []

    script_file = globals().get("__file__")

    if script_file:
        try:
            candidates.append(Path(script_file).resolve())
        except (OSError, RuntimeError):
            pass

    if sys.argv and sys.argv[0]:
        try:
            candidates.append(Path(sys.argv[0]).resolve())
        except (OSError, RuntimeError):
            pass

    try:
        candidates.append(Path.cwd().resolve())
    except (OSError, RuntimeError):
        pass

    for entry in sys.path:
        if entry:
            try:
                candidates.append(Path(entry).resolve())
            except (OSError, RuntimeError):
                continue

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

AUDIT_TABLE = (
    f"{CATALOG_NAME}.metadata.pipeline_audit"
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
# AUDIT TABLE SCHEMA
# ---------------------------------------------------------

AUDIT_SCHEMA = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("source_run_id", StringType(), True),
    StructField("environment", StringType(), False),
    StructField("layer_name", StringType(), False),
    StructField("start_timestamp", TimestampType(), False),
    StructField("end_timestamp", TimestampType(), False),
    StructField("duration_seconds", DoubleType(), False),
    StructField("input_records", LongType(), True),
    StructField("output_records", LongType(), True),
    StructField("status", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("created_timestamp", TimestampType(), False)
])


# ---------------------------------------------------------
# WRITE AUDIT RECORD
# ---------------------------------------------------------

def write_audit_record(
    spark: Any,
    pipeline_run_id: str,
    source_run_id: str | None,
    environment: str,
    layer_name: str,
    start_timestamp: datetime,
    end_timestamp: datetime,
    duration_seconds: float,
    input_records: int | None,
    output_records: int | None,
    status: str,
    error_message: str | None = None
) -> None:
    """
    Write one processing-layer audit record to Delta.
    """

    created_timestamp = datetime.now(
        timezone.utc
    ).replace(tzinfo=None)

    audit_record = [(
        pipeline_run_id,
        source_run_id,
        environment,
        layer_name,
        start_timestamp,
        end_timestamp,
        float(duration_seconds),
        input_records,
        output_records,
        status,
        error_message,
        created_timestamp
    )]

    audit_df = spark.createDataFrame(
        audit_record,
        schema=AUDIT_SCHEMA
    )

    (
        audit_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(AUDIT_TABLE)
    )

    logger.info(
        "Audit record written for %s. Status: %s",
        layer_name,
        status
    )


# ---------------------------------------------------------
# EXECUTE AND AUDIT PIPELINE STAGE
# ---------------------------------------------------------

def execute_audited_stage(
    spark: Any,
    pipeline_run_id: str,
    source_run_id: str | None,
    environment: str,
    layer_name: str,
    action: Any,
    input_records: int | None = None,
    output_count: Any = None
) -> Any:
    """
    Execute a pipeline stage and capture its audit details.
    """

    start_timestamp = datetime.now(
        timezone.utc
    ).replace(tzinfo=None)

    start_time = time.perf_counter()

    logger.info(
        "Starting %s processing.",
        layer_name
    )

    try:

        result = action()

        duration_seconds = (
            time.perf_counter() - start_time
        )

        end_timestamp = datetime.now(
            timezone.utc
        ).replace(tzinfo=None)

        output_records = (
            output_count(result)
            if output_count is not None
            else None
        )

        write_audit_record(
            spark=spark,
            pipeline_run_id=pipeline_run_id,
            source_run_id=source_run_id,
            environment=environment,
            layer_name=layer_name,
            start_timestamp=start_timestamp,
            end_timestamp=end_timestamp,
            duration_seconds=duration_seconds,
            input_records=input_records,
            output_records=output_records,
            status="SUCCESS"
        )

        logger.info(
            "%s completed successfully in %.2f seconds.",
            layer_name,
            duration_seconds
        )

        return result

    except Exception as exc:

        duration_seconds = (
            time.perf_counter() - start_time
        )

        end_timestamp = datetime.now(
            timezone.utc
        ).replace(tzinfo=None)

        logger.exception(
            "%s processing failed.",
            layer_name
        )

        try:

            write_audit_record(
                spark=spark,
                pipeline_run_id=pipeline_run_id,
                source_run_id=source_run_id,
                environment=environment,
                layer_name=layer_name,
                start_timestamp=start_timestamp,
                end_timestamp=end_timestamp,
                duration_seconds=duration_seconds,
                input_records=input_records,
                output_records=None,
                status="FAILED",
                error_message=str(exc)[:4000]
            )

        except Exception:

            logger.exception(
                "Unable to write failure audit for %s.",
                layer_name
            )

        raise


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

    logger.info(
        "%s validation successful.",
        stage_name
    )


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
# GOLD PIPELINE
# ---------------------------------------------------------

def run_gold_pipeline(spark: Any) -> None:
    """
    Execute all Gold dimension, fact and aggregation processes.
    """

    logger.info(
        "Creating Account SCD Type 2 dimension."
    )

    create_dim_account_scd2(spark)
    validate_dim_account_scd2(spark)

    logger.info(
        "Account dimension completed."
    )

    logger.info(
        "Creating Contact dimension."
    )

    create_dim_contact(spark)
    validate_dim_contact(spark)

    logger.info(
        "Contact dimension completed."
    )

    logger.info(
        "Creating Opportunity fact table."
    )

    create_fact_opportunity(spark)
    validate_fact_opportunity(spark)

    logger.info(
        "Opportunity fact completed."
    )

    logger.info(
        "Creating Sales aggregation."
    )

    create_sales_aggregation(spark)
    validate_sales_aggregation(spark)

    logger.info(
        "Gold processing completed successfully."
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

    pipeline_run_id = str(uuid4())
    source_run_id = None

    logger.info("=" * 60)
    logger.info(
        "SALESFORCE INCREMENTAL PIPELINE STARTED"
    )
    logger.info("Environment: %s", environment)
    logger.info("Catalog: %s", CATALOG_NAME)
    logger.info("Pipeline Run ID: %s", pipeline_run_id)
    logger.info("Project root: %s", PROJECT_ROOT)
    logger.info("=" * 60)

    # -----------------------------------------------------
    # STEP 1: RAW INGESTION
    # -----------------------------------------------------

    def run_raw_stage():

        raw_result = run_salesforce_raw_ingestion(
            spark=spark,
            dbutils=dbutils,
            login_url=LOGIN_URL,
            raw_base_path=RAW_BASE_PATH
        )

        validate_raw_result(raw_result)

        return raw_result

    raw_result = execute_audited_stage(
        spark=spark,
        pipeline_run_id=pipeline_run_id,
        source_run_id=None,
        environment=environment,
        layer_name="RAW",
        action=run_raw_stage,
        output_count=lambda result: result.get(
            "total_records", 0
        )
    )

    source_run_id = raw_result["run_id"]

    logger.info(
        "Raw ingestion successful. Run ID: %s",
        source_run_id
    )

    logger.info(
        "Raw records extracted: %s",
        raw_result.get("total_records")
    )

    # -----------------------------------------------------
    # STEP 2: BRONZE
    # -----------------------------------------------------

    def run_bronze_stage():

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

        return bronze_result

    bronze_result = execute_audited_stage(
        spark=spark,
        pipeline_run_id=pipeline_run_id,
        source_run_id=source_run_id,
        environment=environment,
        layer_name="BRONZE",
        action=run_bronze_stage,
        input_records=raw_result.get("total_records", 0),
        output_count=lambda result: result.get(
            "total_records", 0
        )
    )

    logger.info(
        "Bronze processing completed. Records: %s",
        bronze_result.get("total_records")
    )

    # -----------------------------------------------------
    # STEP 3: SILVER
    # -----------------------------------------------------

    def run_silver_stage():

        silver_result = run_salesforce_silver_pipeline(
            spark
        )

        validate_pipeline_result(
            silver_result,
            "Silver pipeline"
        )

        return silver_result

    silver_result = execute_audited_stage(
        spark=spark,
        pipeline_run_id=pipeline_run_id,
        source_run_id=source_run_id,
        environment=environment,
        layer_name="SILVER",
        action=run_silver_stage,
        input_records=bronze_result.get("total_records", 0),
        output_count=lambda result: result.get(
            "total_silver_records", 0
        )
    )

    logger.info(
        "Silver processing completed. Records: %s",
        silver_result.get("total_silver_records")
    )

    # -----------------------------------------------------
    # STEP 4: GOLD
    # -----------------------------------------------------

    execute_audited_stage(
        spark=spark,
        pipeline_run_id=pipeline_run_id,
        source_run_id=source_run_id,
        environment=environment,
        layer_name="GOLD",
        action=lambda: run_gold_pipeline(spark),
        input_records=silver_result.get(
            "total_silver_records", 0
        )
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
    logger.info(
        "SALESFORCE INCREMENTAL PIPELINE COMPLETED"
    )
    logger.info("Environment: %s", environment)
    logger.info("Pipeline Run ID: %s", pipeline_run_id)
    logger.info("Source Run ID: %s", source_run_id)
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
