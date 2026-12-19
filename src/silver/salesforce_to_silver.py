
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


def read_bronze_table(
    spark: SparkSession,
    table_name: str
) -> DataFrame:
    """Read a Salesforce Bronze Delta table."""

    logger.info("Reading Bronze table: %s", table_name)

    return spark.table(table_name)


def standardize_string_columns(
    df: DataFrame
) -> DataFrame:
    """Trim leading and trailing spaces from string columns."""

    for field in df.schema.fields:

        if field.dataType.simpleString() == "string":
            df = df.withColumn(
                field.name,
                trim(col(field.name))
            )

    return df


def remove_duplicate_records(
    df: DataFrame
) -> DataFrame:
    """
    Keep the latest record for each Salesforce Id,
    based on SystemModstamp.
    """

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


def validate_primary_key(
    df: DataFrame,
    object_name: str
) -> None:
    """
    Validate that Salesforce Id is present
    and not null or empty.
    """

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
            "records with invalid Salesforce Id"
        )


def convert_salesforce_data_types(
    df: DataFrame,
    object_name: str
) -> DataFrame:
    """Convert Salesforce timestamp and date fields."""

    if "SystemModstamp" in df.columns:
        df = df.withColumn(
            "SystemModstamp",
            to_timestamp(
                col("SystemModstamp"),
                "yyyy-MM-dd'T'HH:mm:ss.SSSZ"
            )
        )

    if object_name == "Opportunity":
        df = df.withColumn(
            "CloseDate",
            to_date(col("CloseDate"), "yyyy-MM-dd")
        )

    return df


def add_silver_metadata(
    df: DataFrame
) -> DataFrame:
    """Add Silver processing timestamp."""

    return df.withColumn(
        "_silver_processed_timestamp",
        current_timestamp()
    )


def transform_salesforce_data(
    df: DataFrame,
    object_name: str
) -> DataFrame:
    """
    Apply reusable Silver transformations
    to a Salesforce DataFrame.
    """

    logger.info(
        "Starting Silver transformation for %s",
        object_name
    )

    # 1. Remove Salesforce API attributes metadata
    if "attributes" in df.columns:
        df = df.drop("attributes")

    # 2. Standardize string columns
    df = standardize_string_columns(df)

    # 3. Validate primary key
    validate_primary_key(df, object_name)

    # 4. Remove duplicate records
    df = remove_duplicate_records(df)

    # 5. Convert data types
    df = convert_salesforce_data_types(
        df,
        object_name
    )

    # 6. Add Silver processing metadata
    df = add_silver_metadata(df)

    return df


def write_silver_table(
    df: DataFrame,
    target_table: str
) -> None:
    """
    Write the transformed DataFrame
    to a Unity Catalog managed Delta table.
    """

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    logger.info(
        "Silver Delta table written: %s",
        target_table
    )


def process_salesforce_object(
    spark: SparkSession,
    object_name: str,
    source_table: str,
    target_table: str
) -> dict[str, Any]:
    """Process one Salesforce object from Bronze to Silver."""

    logger.info(
        "Processing %s from Bronze to Silver",
        object_name
    )

    # Step 1: Read Bronze
    bronze_df = read_bronze_table(
        spark,
        source_table
    )

    bronze_count = bronze_df.count()

    # Step 2: Transform Bronze data
    silver_df = transform_salesforce_data(
        bronze_df,
        object_name
    )

    # Step 3: Write Silver Delta table
    write_silver_table(
        silver_df,
        target_table
    )

    # Step 4: Validate the Silver table
    silver_count = (
        spark.table(target_table).count()
    )

    if silver_count > bronze_count:
        raise RuntimeError(
            f"Silver count exceeds Bronze count for {object_name}"
        )

    logger.info(
        "%s completed. Bronze: %s | Silver: %s",
        object_name,
        bronze_count,
        silver_count
    )

    return {
        "object_name": object_name,
        "source_table": source_table,
        "target_table": target_table,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "status": "SUCCESS"
    }


def run_salesforce_silver_pipeline(
    spark: SparkSession
) -> dict[str, Any]:
    """Execute Bronze-to-Silver processing for all objects."""

    logger.info("Salesforce Silver pipeline started")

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

    return {
        "objects": results,
        "total_bronze_records": total_bronze,
        "total_silver_records": total_silver,
        "status": "SUCCESS"
    }
