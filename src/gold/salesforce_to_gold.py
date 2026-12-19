
from pyspark.sql import SparkSession


CATALOG_NAME = "adb_de_project_dev"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.salesforce_account"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.dim_account"


def create_dim_account_scd2(spark: SparkSession):

    # --------------------------------------------------
    # STEP 1: Create Gold dimension table
    # --------------------------------------------------

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE}
        (
            account_sk STRING,
            account_id STRING,
            account_name STRING,
            industry STRING,
            phone STRING,
            website STRING,
            annual_revenue DOUBLE,
            billing_city STRING,
            effective_start_timestamp TIMESTAMP,
            effective_end_timestamp TIMESTAMP,
            is_current BOOLEAN,
            created_timestamp TIMESTAMP,
            updated_timestamp TIMESTAMP
        )
        USING DELTA
    """)

    # --------------------------------------------------
    # STEP 2: Prepare source Account records
    # --------------------------------------------------

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW source_account AS

        SELECT
            Id AS account_id,
            Name AS account_name,
            Industry AS industry,
            Phone AS phone,
            Website AS website,
            AnnualRevenue AS annual_revenue,
            BillingCity AS billing_city,
            SystemModstamp AS effective_start_timestamp

        FROM {SOURCE_TABLE}

        WHERE Id IS NOT NULL
          AND SystemModstamp IS NOT NULL
    """)

    # --------------------------------------------------
    # STEP 3: Identify new and changed records
    # --------------------------------------------------

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW scd2_merge_source AS

        SELECT
            source.*

        FROM source_account source

        LEFT JOIN {TARGET_TABLE} target
            ON source.account_id = target.account_id
            AND target.is_current = TRUE

        WHERE
            target.account_id IS NULL

            OR (
                source.effective_start_timestamp >
                target.effective_start_timestamp

                AND (
                    NOT (source.account_name <=> target.account_name)
                    OR NOT (source.industry <=> target.industry)
                    OR NOT (source.phone <=> target.phone)
                    OR NOT (source.website <=> target.website)
                    OR NOT (source.annual_revenue <=> target.annual_revenue)
                    OR NOT (source.billing_city <=> target.billing_city)
                )
            )
    """)

    # --------------------------------------------------
    # STEP 4: Create EXPIRE and INSERT staging records
    # --------------------------------------------------

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW scd2_actions AS

        -- Expire existing current records
        SELECT
            'EXPIRE' AS action_type,
            source.*
        FROM scd2_merge_source source

        UNION ALL

        -- Insert new records and new versions
        SELECT
            'INSERT' AS action_type,
            source.*
        FROM scd2_merge_source source
    """)

    # --------------------------------------------------
    # STEP 5: Apply SCD Type 2 using MERGE INTO
    # --------------------------------------------------

    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS target

        USING scd2_actions AS source

        ON target.account_id = source.account_id
           AND target.is_current = TRUE
           AND source.action_type = 'EXPIRE'

        WHEN MATCHED THEN UPDATE SET

            target.effective_end_timestamp =
                source.effective_start_timestamp,

            target.is_current = FALSE,

            target.updated_timestamp = current_timestamp()

        WHEN NOT MATCHED
             AND source.action_type = 'INSERT'

        THEN INSERT
        (
            account_sk,
            account_id,
            account_name,
            industry,
            phone,
            website,
            annual_revenue,
            billing_city,
            effective_start_timestamp,
            effective_end_timestamp,
            is_current,
            created_timestamp,
            updated_timestamp
        )

        VALUES
        (
            sha2(
                concat_ws(
                    '|',
                    source.account_id,
                    CAST(source.effective_start_timestamp AS STRING)
                ),
                256
            ),

            source.account_id,
            source.account_name,
            source.industry,
            source.phone,
            source.website,
            source.annual_revenue,
            source.billing_city,

            source.effective_start_timestamp,

            TIMESTAMP '9999-12-31 00:00:00',

            TRUE,

            current_timestamp(),
            current_timestamp()
        )
    """)

    print("Gold Account SCD Type 2 processing completed successfully.")


# --------------------------------------------------
# STEP 6: Validation function
# --------------------------------------------------

def validate_dim_account_scd2(spark: SparkSession):

    spark.sql(f"""
        SELECT
            account_id,
            account_name,
            industry,
            effective_start_timestamp,
            effective_end_timestamp,
            is_current
        FROM {TARGET_TABLE}
        ORDER BY account_name, effective_start_timestamp
    """).show(truncate=False)
