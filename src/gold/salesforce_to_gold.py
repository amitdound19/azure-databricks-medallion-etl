
def create_dim_account_scd2(spark):

    # Step 1: Create Gold dimension table if it does not exist
    spark.sql("""
        CREATE TABLE IF NOT EXISTS adb_de_project_dev.gold.dim_account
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

    # Step 2: Prepare source data
    spark.sql("""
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

        FROM adb_de_project_dev.silver.salesforce_account

        WHERE Id IS NOT NULL
    """)

    # Step 3: Identify new and changed records
    # NULL merge key forces changed records to be inserted
    # after their existing versions are expired.

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW scd2_merge_source AS

        SELECT
            CASE
                WHEN target.account_id IS NOT NULL
                     AND (
                         NOT (source.account_name <=> target.account_name)
                         OR NOT (source.industry <=> target.industry)
                         OR NOT (source.phone <=> target.phone)
                         OR NOT (source.website <=> target.website)
                         OR NOT (source.annual_revenue <=> target.annual_revenue)
                         OR NOT (source.billing_city <=> target.billing_city)
                     )
                     AND source.effective_start_timestamp >
                         target.effective_start_timestamp
                THEN NULL

                ELSE source.account_id
            END AS merge_key,

            source.*

        FROM source_account source

        LEFT JOIN adb_de_project_dev.gold.dim_account target
            ON source.account_id = target.account_id
            AND target.is_current = TRUE
    """)

    # Step 4: Expire old records and insert new versions
    spark.sql("""
        MERGE INTO adb_de_project_dev.gold.dim_account AS target

        USING scd2_merge_source AS source

        ON target.account_id = source.merge_key
           AND target.is_current = TRUE

        WHEN MATCHED AND (
            NOT (source.account_name <=> target.account_name)
            OR NOT (source.industry <=> target.industry)
            OR NOT (source.phone <=> target.phone)
            OR NOT (source.website <=> target.website)
            OR NOT (source.annual_revenue <=> target.annual_revenue)
            OR NOT (source.billing_city <=> target.billing_city)
        )
        AND source.effective_start_timestamp >
            target.effective_start_timestamp

        THEN UPDATE SET
            target.effective_end_timestamp =
                source.effective_start_timestamp,
            target.is_current = FALSE,
            target.updated_timestamp = current_timestamp()

        WHEN NOT MATCHED THEN INSERT (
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
        VALUES (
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

    print("SCD Type 2 processing completed successfully.")
