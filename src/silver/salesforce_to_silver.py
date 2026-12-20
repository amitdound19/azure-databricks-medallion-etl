
import logging
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    lit,
    row_number,
    struct,
    to_date,
    to_json,
    to_timestamp,
    trim,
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
            | to_timestamp(col("SystemModstamp")).isNull(),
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
                | to_date(col("CloseDate"), "yyyy-MM-dd").isNull(),
                lit("INVALID_OR_MISSING_CLOSEDATE")
            ),
            when(
                col("Amount").cast("double") < 0,
                lit("NEGATIVE_OPPORTUNITY_AMOUNT")
            ),
            when(
                col("Amount").isNotNull()
                & col("Amount").cast("double").isNull(),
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
        "Quarantining %s invalid %s records.",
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

    (
        quarantine_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(QUARANTINE_TABLE)
    )

    logger.info(
        "%s invalid records saved to %s.",
        rejected_count,
        QUARANTINE_TABLE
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
            to_timestamp(col("SystemModstamp"))
        )

    if object_name == "Opportunity":

        df = df.withColumn(
            "CloseDate",
            to_date(col("CloseDate"), "yyyy-MM-dd")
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

    # 1. Remove Salesforce API attributes metadata.
    if "attributes" in df.columns:
        df = df.drop("attributes")

    # 2. Standardize string columns.
    df = standardize_string_columns(df)

    # 3. Remove duplicate records.
    df = remove_duplicate_records(df)

    # 4. Convert data types.
    df = convert_salesforce_data_types(
        df,
        object_name
    )

    # 5. Add Silver metadata.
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

    # Step 1: Read Bronze.
    bronze_df = read_bronze_table(
        spark,
        source_table
    )

    bronze_count = bronze_df.count()

    # Step 2: Remove Salesforce API attributes.
    if "attributes" in bronze_df.columns:
        bronze_df = bronze_df.drop("attributes")

    # Step 3: Standardize strings.
    bronze_df = standardize_string_columns(bronze_df)

    # Step 4: Apply data quality validation.
    valid_df, invalid_df = validate_salesforce_records(
        bronze_df,
        object_name
    )

    valid_count = valid_df.count()

    # Step 5: Save invalid records to quarantine.
    rejected_count = write_quarantine_records(
        invalid_df=invalid_df,
        object_name=object_name,
        run_id=run_id
    )

    # Step 6: Remove duplicates from valid records.
    deduplicated_df = remove_duplicate_records(valid_df)

    silver_before_metadata_count = deduplicated_df.count()

    duplicate_count = valid_count - silver_before_metadata_count

    # Step 7: Convert types and add metadata.
    silver_df = convert_salesforce_data_types(
        deduplicated_df,
        object_name
    )

    silver_df = add_silver_metadata(silver_df)

    # Step 8: Write Silver Delta table.
    write_silver_table(
        silver_df,
        target_table
    )

    # Step 9: Validate Silver table.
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
