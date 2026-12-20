
import logging
from typing import Any

from delta.tables import DeltaTable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    expr,
    lit,
    row_number,
    struct,
    to_date,
    to_json,
    trim,
    try_to_timestamp,
    when
)
from pyspark.sql.window import Window


logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

CATALOG_NAME = "adb_de_project_dev"

QUARANTINE_TABLE = (
    f"{CATALOG_NAME}.metadata.quarantine_records"
)

SALESFORCE_TABLES = {
    "Account": {
        "source": f"{CATALOG_NAME}.bronze.salesforce_account",
        "target": f"{CATALOG_NAME}.silver.salesforce_account"
    },
    "Contact": {
        "source": f"{CATALOG_NAME}.bronze.salesforce_contact",
        "target": f"{CATALOG_NAME}.silver.salesforce_contact"
    },
    "Opportunity": {
        "source": f"{CATALOG_NAME}.bronze.salesforce_opportunity",
        "target": f"{CATALOG_NAME}.silver.salesforce_opportunity"
    }
}


# ---------------------------------------------------------
# READ BRONZE TABLE
# ---------------------------------------------------------

def read_bronze_table(
    spark: SparkSession,
    table_name: str
) -> DataFrame:

    logger.info("Reading Bronze table: %s", table_name)

    return spark.table(table_name)


# ---------------------------------------------------------
# STANDARDIZE STRING COLUMNS
# ---------------------------------------------------------

def standardize_string_columns(
    df: DataFrame
) -> DataFrame:

    logger.info("Standardizing string columns.")

    for field in df.schema.fields:

        if field.dataType.simpleString() == "string":

            df = df.withColumn(
                field.name,
                trim(col(field.name))
            )

    return df


# ---------------------------------------------------------
# VALIDATE SALESFORCE RECORDS
# ---------------------------------------------------------

def validate_salesforce_records(
    df: DataFrame,
    object_name: str
) -> tuple[DataFrame, DataFrame]:

    logger.info(
        "Applying data quality rules for %s.",
        object_name
    )

    required_columns = ["Id", "SystemModstamp"]

    if object_name == "Account":
        required_columns.append("Name")

    elif object_name == "Contact":
        required_columns.append("LastName")

    elif object_name == "Opportunity":
        required_columns.extend(["Name", "CloseDate", "Amount"])

    missing_columns = [
        column_name
        for column_name in required_columns
        if column_name not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{object_name} is missing required columns: "
            f"{missing_columns}"
        )

    rejection_reasons = [
        when(
            col("Id").isNull() | (trim(col("Id")) == ""),
            lit("INVALID_OR_MISSING_ID")
        ),
        when(
            col("SystemModstamp").isNull()
            | (trim(col("SystemModstamp")) == "")
            | try_to_timestamp(col("SystemModstamp")).isNull(),
            lit("INVALID_OR_MISSING_SYSTEMMODSTAMP")
        )
    ]

    if object_name == "Account":

        rejection_reasons.append(
            when(
                col("Name").isNull() | (trim(col("Name")) == ""),
                lit("MISSING_ACCOUNT_NAME")
            )
        )

    elif object_name == "Contact":

        rejection_reasons.append(
            when(
                col("LastName").isNull()
                | (trim(col("LastName")) == ""),
                lit("MISSING_CONTACT_LASTNAME")
            )
        )

    elif object_name == "Opportunity":

        rejection_reasons.extend([
            when(
                col("Name").isNull() | (trim(col("Name")) == ""),
                lit("MISSING_OPPORTUNITY_NAME")
            ),
            when(
                col("CloseDate").isNull()
                | try_to_timestamp(
                    col("CloseDate"),
                    lit("yyyy-MM-dd")
                ).isNull(),
                lit("INVALID_OR_MISSING_CLOSEDATE")
            ),
            when(
                expr("try_cast(Amount AS DOUBLE)") < 0,
                lit("NEGATIVE_OPPORTUNITY_AMOUNT")
            ),
            when(
                col("Amount").isNotNull()
                & expr("try_cast(Amount AS DOUBLE)").isNull(),
                lit("INVALID_OPPORTUNITY_AMOUNT")
            )
        ])

    validated_df = df.withColumn(
        "_quarantine_reason",
        concat_ws("|", *rejection_reasons)
    )

    valid_df = validated_df.filter(
        col("_quarantine_reason") == ""
    ).drop("_quarantine_reason")

    invalid_df = validated_df.filter(
        col("_quarantine_reason") != ""
    )

    return valid_df, invalid_df


# ---------------------------------------------------------
# WRITE INVALID RECORDS TO QUARANTINE
# ---------------------------------------------------------

def write_quarantine_records(
    invalid_df: DataFrame,
    object_name: str,
    run_id: str
) -> int:

    rejected_count = invalid_df.count()

    if rejected_count == 0:

        logger.info(
            "No invalid records found for %s.",
            object_name
        )

        return 0

    logger.warning(
        "Processing %s invalid %s records.",
        rejected_count,
        object_name
    )

    original_columns = [
        column_name
        for column_name in invalid_df.columns
        if column_name != "_quarantine_reason"
    ]

    quarantine_df = invalid_df.select(
        lit(object_name).alias("object_name"),
        col("Id").cast("string").alias("record_id"),
        to_json(
            struct(*[
                col(column_name)
                for column_name in original_columns
            ])
        ).alias("record_json"),
        col("_quarantine_reason").alias("quarantine_reason"),
        lit(run_id).alias("run_id"),
        current_timestamp().alias("quarantined_at")
    )

    # Remove duplicate records from the source DataFrame
    # before executing Delta MERGE.

    quarantine_df = quarantine_df.dropDuplicates([
        "object_name",
        "run_id",
        "quarantine_reason",
        "record_json"
    ])

    spark = invalid_df.sparkSession

    # First-time table creation.

    if not spark.catalog.tableExists(QUARANTINE_TABLE):

        (
            quarantine_df.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(QUARANTINE_TABLE)
        )

        logger.info(
            "Quarantine table created: %s",
            QUARANTINE_TABLE
        )

    else:

        # Existing table: use Delta MERGE to avoid duplicates.

        target = DeltaTable.forName(
            spark,
            QUARANTINE_TABLE
        )

        merge_condition = """
            target.object_name = source.object_name
            AND target.run_id = source.run_id
            AND target.quarantine_reason = source.quarantine_reason
            AND target.record_json = source.record_json
        """

        (
            target.alias("target")
            .merge(
                quarantine_df.alias("source"),
                merge_condition
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        logger.info(
            "Quarantine Delta MERGE completed for %s.",
            object_name
        )

    logger.info(
        "%s invalid records processed for %s.",
        rejected_count,
        object_name
    )

    return rejected_count


# ---------------------------------------------------------
# REMOVE DUPLICATE RECORDS
# ---------------------------------------------------------

def remove_duplicate_records(
    df: DataFrame
) -> DataFrame:

    logger.info("Removing duplicate Salesforce records.")

    ordering_columns = [
        col("SystemModstamp").desc_nulls_last()
    ]

    if "_ingestion_timestamp" in df.columns:

        ordering_columns.append(
            col("_ingestion_timestamp").desc_nulls_last()
        )

    window_spec = (
        Window
        .partitionBy("Id")
        .orderBy(*ordering_columns)
    )

    deduplicated_df = (
        df
        .withColumn(
            "_row_number",
            row_number().over(window_spec)
        )
        .filter(col("_row_number") == 1)
        .drop("_row_number")
    )

    return deduplicated_df


# ---------------------------------------------------------
# CONVERT SALESFORCE DATA TYPES
# ---------------------------------------------------------

def convert_salesforce_data_types(
    df: DataFrame,
    object_name: str
) -> DataFrame:

    logger.info(
        "Converting data types for %s.",
        object_name
    )

    if "SystemModstamp" in df.columns:

        df = df.withColumn(
            "SystemModstamp",
            try_to_timestamp(col("SystemModstamp"))
        )

    if object_name == "Opportunity":

        df = df.withColumn(
            "CloseDate",
            to_date(
                try_to_timestamp(
                    col("CloseDate"),
                    lit("yyyy-MM-dd")
                )
            )
        )

    return df


# ---------------------------------------------------------
# ADD SILVER METADATA
# ---------------------------------------------------------

def add_silver_metadata(
    df: DataFrame
) -> DataFrame:

    return df.withColumn(
        "_silver_processed_timestamp",
        current_timestamp()
    )


# ---------------------------------------------------------
# TRANSFORM SALESFORCE DATA
# ---------------------------------------------------------

def transform_salesforce_data(
    df: DataFrame,
    object_name: str
) -> DataFrame:

    logger.info(
        "Starting Silver transformation for %s.",
        object_name
    )

    if "attributes" in df.columns:
        df = df.drop("attributes")

    df = standardize_string_columns(df)

    df = remove_duplicate_records(df)

    df = convert_salesforce_data_types(
        df,
        object_name
    )

    df = add_silver_metadata(df)

    return df


# ---------------------------------------------------------
# WRITE SILVER TABLE
# ---------------------------------------------------------

def write_silver_table(
    df: DataFrame,
    target_table: str
) -> None:

    logger.info(
        "Writing Silver Delta table: %s",
        target_table
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    logger.info(
        "Silver Delta table written successfully: %s",
        target_table
    )


# ---------------------------------------------------------
# PROCESS SALESFORCE OBJECT
# ---------------------------------------------------------

def process_salesforce_object(
    spark: SparkSession,
    object_name: str,
    source_table: str,
    target_table: str,
    run_id: str = "UNKNOWN"
) -> dict[str, Any]:

    logger.info(
        "Processing %s from Bronze to Silver.",
        object_name
    )

    bronze_df = read_bronze_table(
        spark,
        source_table
    )

    bronze_count = bronze_df.count()

    if "attributes" in bronze_df.columns:
        bronze_df = bronze_df.drop("attributes")

    bronze_df = standardize_string_columns(bronze_df)

    valid_df, invalid_df = validate_salesforce_records(
        bronze_df,
        object_name
    )

    valid_count = valid_df.count()

    rejected_count = write_quarantine_records(
        invalid_df=invalid_df,
        object_name=object_name,
        run_id=run_id
    )

    deduplicated_df = remove_duplicate_records(valid_df)

    silver_before_metadata_count = deduplicated_df.count()

    duplicate_count = valid_count - silver_before_metadata_count

    silver_df = convert_salesforce_data_types(
        deduplicated_df,
        object_name
    )

    silver_df = add_silver_metadata(silver_df)

    write_silver_table(
        silver_df,
        target_table
    )

    actual_silver_count = (
        spark.table(target_table).count()
    )

    if actual_silver_count != silver_before_metadata_count:

        raise RuntimeError(
            f"Silver validation failed for {object_name}. "
            f"Expected: {silver_before_metadata_count}, "
            f"Actual: {actual_silver_count}"
        )

    if actual_silver_count > valid_count:

        raise RuntimeError(
            f"Silver count exceeds valid record count "
            f"for {object_name}."
        )

    logger.info(
        "%s completed. Bronze: %s | Valid: %s | "
        "Rejected: %s | Duplicates: %s | Silver: %s",
        object_name,
        bronze_count,
        valid_count,
        rejected_count,
        duplicate_count,
        actual_silver_count
    )

    return {
        "object_name": object_name,
        "source_table": source_table,
        "target_table": target_table,
        "bronze_count": bronze_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "duplicate_count": duplicate_count,
        "silver_count": actual_silver_count,
        "status": "SUCCESS"
    }


# ---------------------------------------------------------
# MAIN SILVER PIPELINE
# ---------------------------------------------------------

def run_salesforce_silver_pipeline(
    spark: SparkSession,
    run_id: str = "UNKNOWN"
) -> dict[str, Any]:

    logger.info("Salesforce Silver pipeline started.")

    results = {}

    for object_name, tables in SALESFORCE_TABLES.items():

        result = process_salesforce_object(
            spark=spark,
            object_name=object_name,
            source_table=tables["source"],
            target_table=tables["target"],
            run_id=run_id
        )

        results[object_name] = result

    total_bronze = sum(
        item["bronze_count"]
        for item in results.values()
    )

    total_valid = sum(
        item["valid_count"]
        for item in results.values()
    )

    total_rejected = sum(
        item["rejected_count"]
        for item in results.values()
    )

    total_duplicates = sum(
        item["duplicate_count"]
        for item in results.values()
    )

    total_silver = sum(
        item["silver_count"]
        for item in results.values()
    )

    logger.info(
        "Salesforce Silver pipeline completed. "
        "Bronze: %s | Valid: %s | Rejected: %s | "
        "Duplicates: %s | Silver: %s",
        total_bronze,
        total_valid,
        total_rejected,
        total_duplicates,
        total_silver
    )

    return {
        "objects": results,
        "total_bronze_records": total_bronze,
        "total_valid_records": total_valid,
        "total_rejected_records": total_rejected,
        "total_duplicate_records": total_duplicates,
        "total_silver_records": total_silver,
        "status": "SUCCESS"
    }
