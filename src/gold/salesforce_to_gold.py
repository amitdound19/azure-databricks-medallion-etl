
from pyspark.sql import SparkSession


CATALOG_NAME = "adb_de_project_dev"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.salesforce_account"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.dim_account"


def create_dim_account_scd2(spark: SparkSession):

    # STEP 1: Create Gold dimension table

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

    # STEP 2: Prepare source records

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

    # STEP 3: Check for duplicate source account IDs

    duplicate_count = spark.sql("""
        SELECT COUNT(*) AS duplicate_count
        FROM (
            SELECT account_id
            FROM source_account
            GROUP BY account_id
            HAVING COUNT(*) > 1
        )
    """).first()["duplicate_count"]

    if duplicate_count > 0:
        raise ValueError(
            f"Source contains {duplicate_count} duplicate account IDs."
        )

    # STEP 4: Expire changed current records

    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS target

        USING source_account AS source

        ON target.account_id = source.account_id
           AND target.is_current = TRUE

        WHEN MATCHED AND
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

        THEN UPDATE SET

            target.effective_end_timestamp =
                source.effective_start_timestamp,

            target.is_current = FALSE,

            target.updated_timestamp = current_timestamp()
    """)

    # STEP 5: Insert new accounts and changed versions

    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS target

        USING source_account AS source

        ON target.account_id = source.account_id
           AND target.is_current = TRUE

        WHEN NOT MATCHED THEN INSERT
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



def create_dim_contact(spark: SparkSession):

    source_table = (
        "adb_de_project_dev.silver.salesforce_contact"
    )

    target_table = (
        "adb_de_project_dev.gold.dim_contact"
    )

    # STEP 1: Create Gold Contact dimension

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        (
            contact_sk STRING,
            contact_id STRING,
            first_name STRING,
            last_name STRING,
            email STRING,
            phone STRING,
            account_id STRING,
            created_timestamp TIMESTAMP,
            updated_timestamp TIMESTAMP
        )
        USING DELTA
    """)

    # STEP 2: Prepare source records

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW source_contact AS

        SELECT
            Id AS contact_id,
            FirstName AS first_name,
            LastName AS last_name,
            Email AS email,
            Phone AS phone,
            AccountId AS account_id

        FROM {source_table}

        WHERE Id IS NOT NULL
    """)

    # STEP 3: Remove duplicate source IDs

    duplicate_count = spark.sql("""
        SELECT COUNT(*) AS duplicate_count
        FROM (
            SELECT contact_id
            FROM source_contact
            GROUP BY contact_id
            HAVING COUNT(*) > 1
        )
    """).first()["duplicate_count"]

    if duplicate_count > 0:
        raise ValueError(
            f"Found {duplicate_count} duplicate Contact IDs."
        )

    # STEP 4: Apply SCD Type 1 using MERGE INTO

    spark.sql(f"""
        MERGE INTO {target_table} AS target

        USING source_contact AS source

        ON target.contact_id = source.contact_id

        WHEN MATCHED AND (
            NOT (target.first_name <=> source.first_name)
            OR NOT (target.last_name <=> source.last_name)
            OR NOT (target.email <=> source.email)
            OR NOT (target.phone <=> source.phone)
            OR NOT (target.account_id <=> source.account_id)
        )

        THEN UPDATE SET

            target.first_name = source.first_name,
            target.last_name = source.last_name,
            target.email = source.email,
            target.phone = source.phone,
            target.account_id = source.account_id,
            target.updated_timestamp = current_timestamp()

        WHEN NOT MATCHED THEN INSERT
        (
            contact_sk,
            contact_id,
            first_name,
            last_name,
            email,
            phone,
            account_id,
            created_timestamp,
            updated_timestamp
        )

        VALUES
        (
            sha2(source.contact_id, 256),
            source.contact_id,
            source.first_name,
            source.last_name,
            source.email,
            source.phone,
            source.account_id,
            current_timestamp(),
            current_timestamp()
        )
    """)

    print("Gold Contact SCD Type 1 processing completed successfully.")


def validate_dim_contact(spark: SparkSession):

    spark.sql("""
        SELECT *
        FROM adb_de_project_dev.gold.dim_contact
        ORDER BY last_name
    """).show(truncate=False)




def create_fact_opportunity(spark: SparkSession):

    source_table = (
        "adb_de_project_dev.silver.salesforce_opportunity"
    )

    account_table = (
        "adb_de_project_dev.gold.dim_account"
    )

    target_table = (
        "adb_de_project_dev.gold.fact_opportunity"
    )

    # STEP 1: Create Gold Fact table

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        (
            opportunity_sk STRING,
            opportunity_id STRING,
            opportunity_name STRING,
            account_sk STRING,
            account_id STRING,
            stage_name STRING,
            amount DOUBLE,
            close_date DATE,
            probability DOUBLE,
            created_timestamp TIMESTAMP,
            updated_timestamp TIMESTAMP
        )
        USING DELTA
    """)

    # STEP 2: Prepare Opportunity source data
    # Join with current Account dimension to get account_sk

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW source_opportunity AS

        SELECT
            o.Id AS opportunity_id,
            o.Name AS opportunity_name,
            a.account_sk,
            o.AccountId AS account_id,
            o.StageName AS stage_name,
            o.Amount AS amount,
            o.CloseDate AS close_date,
            o.Probability AS probability

        FROM {source_table} o

        LEFT JOIN {account_table} a
            ON o.AccountId = a.account_id
            AND a.is_current = TRUE

        WHERE o.Id IS NOT NULL
    """)

    # STEP 3: Validate duplicate Opportunity IDs

    duplicate_count = spark.sql("""
        SELECT COUNT(*) AS duplicate_count

        FROM (
            SELECT opportunity_id
            FROM source_opportunity
            GROUP BY opportunity_id
            HAVING COUNT(*) > 1
        )
    """).first()["duplicate_count"]

    if duplicate_count > 0:
        raise ValueError(
            f"Found {duplicate_count} duplicate Opportunity IDs."
        )

    # STEP 4: Check missing Account dimension references

    missing_account_count = spark.sql("""
        SELECT COUNT(*) AS missing_count
        FROM source_opportunity
        WHERE account_sk IS NULL
    """).first()["missing_count"]

    if missing_account_count > 0:
        raise ValueError(
            f"Found {missing_account_count} opportunities "
            "without a matching current Account dimension."
        )

    # STEP 5: Merge Opportunity records into Gold

    spark.sql(f"""
        MERGE INTO {target_table} AS target

        USING source_opportunity AS source

        ON target.opportunity_id = source.opportunity_id

        WHEN MATCHED AND (
            NOT (target.opportunity_name <=> source.opportunity_name)
            OR NOT (target.account_sk <=> source.account_sk)
            OR NOT (target.account_id <=> source.account_id)
            OR NOT (target.stage_name <=> source.stage_name)
            OR NOT (target.amount <=> source.amount)
            OR NOT (target.close_date <=> source.close_date)
            OR NOT (target.probability <=> source.probability)
        )

        THEN UPDATE SET

            target.opportunity_name = source.opportunity_name,
            target.account_sk = source.account_sk,
            target.account_id = source.account_id,
            target.stage_name = source.stage_name,
            target.amount = source.amount,
            target.close_date = source.close_date,
            target.probability = source.probability,
            target.updated_timestamp = current_timestamp()

        WHEN NOT MATCHED THEN INSERT
        (
            opportunity_sk,
            opportunity_id,
            opportunity_name,
            account_sk,
            account_id,
            stage_name,
            amount,
            close_date,
            probability,
            created_timestamp,
            updated_timestamp
        )

        VALUES
        (
            sha2(source.opportunity_id, 256),
            source.opportunity_id,
            source.opportunity_name,
            source.account_sk,
            source.account_id,
            source.stage_name,
            source.amount,
            source.close_date,
            source.probability,
            current_timestamp(),
            current_timestamp()
        )
    """)

    print("Gold Fact Opportunity processing completed successfully.")


# STEP 6: Validate Fact Opportunity

def validate_fact_opportunity(spark: SparkSession):

    spark.sql("""
        SELECT
            opportunity_id,
            opportunity_name,
            account_id,
            account_sk,
            stage_name,
            amount,
            close_date,
            probability
        FROM adb_de_project_dev.gold.fact_opportunity
        ORDER BY opportunity_name
    """).show(truncate=False)



def create_sales_aggregation(spark: SparkSession):

    fact_table = (
        "adb_de_project_dev.gold.fact_opportunity"
    )

    account_table = (
        "adb_de_project_dev.gold.dim_account"
    )

    target_table = (
        "adb_de_project_dev.gold.sales_aggregation"
    )

    # STEP 1: Create account-level sales aggregation

    spark.sql(f"""
        CREATE OR REPLACE TABLE {target_table}
        USING DELTA
        AS

        SELECT
            'ACCOUNT' AS aggregation_type,

            a.account_id,
            a.account_name,

            f.stage_name,

            COUNT(f.opportunity_id) AS opportunity_count,

            SUM(f.amount) AS total_opportunity_amount,

            AVG(f.amount) AS average_opportunity_amount,

            current_timestamp() AS aggregation_timestamp

        FROM {fact_table} f

        INNER JOIN {account_table} a
            ON f.account_id = a.account_id
            AND a.is_current = TRUE

        GROUP BY
            a.account_id,
            a.account_name,
            f.stage_name
    """)

    # STEP 2: Add stage-level sales aggregation

    spark.sql(f"""
        INSERT INTO {target_table}

        SELECT
            'STAGE' AS aggregation_type,

            CAST(NULL AS STRING) AS account_id,

            CAST(NULL AS STRING) AS account_name,

            stage_name,

            COUNT(opportunity_id) AS opportunity_count,

            SUM(amount) AS total_opportunity_amount,

            AVG(amount) AS average_opportunity_amount,

            current_timestamp() AS aggregation_timestamp

        FROM {fact_table}

        GROUP BY stage_name
    """)

    print("Gold Sales Aggregation completed successfully.")


# STEP 3: Validate sales aggregation

def validate_sales_aggregation(spark: SparkSession):

    spark.sql("""
        SELECT *
        FROM adb_de_project_dev.gold.sales_aggregation
        ORDER BY aggregation_type, account_name, stage_name
    """).show(truncate=False)
