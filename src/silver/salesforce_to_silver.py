
import logging
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    row_number,
    trim,
    to_timestamp,
    to_date
)
from pyspark.sql.window import Window


logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

CATALOG_NAME = "adb_de_project_dev"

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
# REMOVE DUPLICATE RECORDS
# ---------------------------------------------------------

def remove_duplicate_records(
    df: DataFrame
) -> DataFrame:

    logger.info("Removing duplicate Salesforce records.")

    window_spec = (
        Window
        .partitionBy("Id")
        .orderBy(
            col("SystemModstamp").desc_nulls_last(),
            col("_ingestion_timestamp").desc_nulls_last()
        )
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
# VALIDATE PRIMARY KEY
# ---------------------------------------------------------

def validate_primary_key(
    df: DataFrame,
    object_name: str
) -> None:

    logger.info(
        "Validating primary key for %s.",
        object_name
    )

    invalid_count = (
        df.filter(
            col("Id").isNull() |
            (trim(col("Id")) == "")
        )
        .count()
    )

    if invalid_count > 0:

        raise ValueError(
            f"{object_name} contains {invalid_count} "
            "records with invalid Salesforce Id."
        )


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

    # 3. Validate Salesforce primary key.
    validate_primary_key(df, object_name)

    # 4. Remove duplicate records.
    df = remove_duplicate_records(df)

    # 5. Convert data types.
    df = convert_salesforce_data_types(
        df,
        object_name
    )

    # 6. Add Silver metadata.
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
    target_table: str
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

    # Step 2: Transform Bronze data.
    silver_df = transform_salesforce_data(
        bronze_df,
        object_name
    )

    # Step 3: Calculate expected deduplicated records.
    expected_silver_count = silver_df.count()

    # Step 4: Write Silver Delta table.
    write_silver_table(
        silver_df,
        target_table
    )

    # Step 5: Validate Silver table.
    actual_silver_count = (
        spark.table(target_table).count()
    )

    if actual_silver_count != expected_silver_count:

        raise RuntimeError(
            f"Silver validation failed for {object_name}. "
            f"Expected: {expected_silver_count}, "
            f"Actual: {actual_silver_count}"
        )

    if actual_silver_count > bronze_count:

        raise RuntimeError(
            f"Silver count exceeds Bronze count for {object_name}."
        )

    logger.info(
        "%s completed. Bronze: %s | Silver: %s",
        object_name,
        bronze_count,
        actual_silver_count
    )

    return {
        "object_name": object_name,
        "source_table": source_table,
        "target_table": target_table,
        "bronze_count": bronze_count,
        "silver_count": actual_silver_count,
        "status": "SUCCESS"
    }


# ---------------------------------------------------------
# MAIN SILVER PIPELINE
# ---------------------------------------------------------

def run_salesforce_silver_pipeline(
    spark: SparkSession
) -> dict[str, Any]:

    logger.info("Salesforce Silver pipeline started.")

    results = {}

    for object_name, tables in SALESFORCE_TABLES.items():

        result = process_salesforce_object(
            spark=spark,
            object_name=object_name,
            source_table=tables["source"],
            target_table=tables["target"]
        )

        results[object_name] = result

    total_bronze = sum(
        item["bronze_count"]
        for item in results.values()
    )

    total_silver = sum(
        item["silver_count"]
        for item in results.values()
    )

    logger.info(
        "Salesforce Silver pipeline completed. "
        "Bronze: %s | Silver: %s",
        total_bronze,
        total_silver
    )

    return {
        "objects": results,
        "total_bronze_records": total_bronze,
        "total_silver_records": total_silver,
        "status": "SUCCESS"
    }
