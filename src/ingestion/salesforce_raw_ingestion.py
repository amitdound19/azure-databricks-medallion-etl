
import json
import logging
from datetime import datetime, timezone, timedelta
from typing import Any

import requests

from src.ingestion.salesforce_auth import get_salesforce_access_token
from src.ingestion.api_extraction import extract_salesforce_records


logger = logging.getLogger(__name__)


CATALOG_NAME = "adb_de_project_dev"
WATERMARK_TABLE = (
    f"{CATALOG_NAME}.metadata.ingestion_watermark"
)

OVERLAP_MINUTES = 5


SALESFORCE_QUERIES = {
    "Account": """
        SELECT Id, Name, Industry, Phone, Website,
               AnnualRevenue, BillingCity, SystemModstamp
        FROM Account
    """,

    "Contact": """
        SELECT Id, FirstName, LastName, Email,
               Phone, AccountId, SystemModstamp
        FROM Contact
    """,

    "Opportunity": """
        SELECT Id, Name, AccountId, StageName,
               Amount, CloseDate, Probability, SystemModstamp
        FROM Opportunity
    """
}


def get_salesforce_api_version(
    instance_url: str,
    access_token: str
) -> str:
    """Discover the latest available Salesforce REST API version."""

    response = requests.get(
        f"{instance_url.rstrip('/')}/services/data/",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json"
        },
        timeout=30
    )

    response.raise_for_status()

    versions = response.json()

    if not versions:
        raise ValueError("No Salesforce API versions were returned")

    return versions[-1]["version"]


def get_salesforce_watermarks(
    spark: Any
) -> dict[str, datetime]:
    """
    Read the last successfully processed watermark
    for each Salesforce object.
    """

    watermark_df = spark.table(WATERMARK_TABLE)

    rows = (
        watermark_df
        .filter("source_name = 'Salesforce'")
        .select(
            "object_name",
            "last_successful_systemmodstamp"
        )
        .collect()
    )

    watermarks = {
        row["object_name"]: row["last_successful_systemmodstamp"]
        for row in rows
    }

    for object_name in SALESFORCE_QUERIES:

        if object_name not in watermarks:
            raise ValueError(
                f"Watermark not found for Salesforce {object_name}"
            )

        if watermarks[object_name] is None:
            raise ValueError(
                f"Watermark is NULL for Salesforce {object_name}"
            )

    return watermarks


def build_incremental_soql(
    base_query: str,
    watermark: datetime
) -> str:
    """
    Build an incremental SOQL query using SystemModstamp.

    A five-minute overlap protects against timestamp-boundary
    issues. Downstream deduplication handles repeated records.
    """

    if watermark.tzinfo is None:
        watermark = watermark.replace(tzinfo=timezone.utc)
    else:
        watermark = watermark.astimezone(timezone.utc)

    extraction_start = (
        watermark - timedelta(minutes=OVERLAP_MINUTES)
    )

    watermark_string = extraction_start.strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    incremental_query = (
        base_query.strip().rstrip(";")
        + f" WHERE SystemModstamp >= {watermark_string}"
    )

    return incremental_query


def extract_salesforce_objects(
    salesforce_auth: dict[str, str],
    watermarks: dict[str, datetime],
    api_version: str | None = None
) -> dict[str, list[dict[str, Any]]]:
    """
    Incrementally extract Account, Contact and Opportunity
    records using individual SystemModstamp watermarks.
    """

    instance_url = salesforce_auth["instance_url"]
    access_token = salesforce_auth["access_token"]

    if api_version is None:
        api_version = get_salesforce_api_version(
            instance_url,
            access_token
        )

    extracted_data = {}

    for object_name, base_query in SALESFORCE_QUERIES.items():

        logger.info(
            "Starting incremental extraction for %s",
            object_name
        )

        watermark = watermarks[object_name]

        soql_query = build_incremental_soql(
            base_query=base_query,
            watermark=watermark
        )

        logger.info(
            "%s extraction watermark: %s",
            object_name,
            watermark
        )

        records = extract_salesforce_records(
            instance_url=instance_url,
            api_version=api_version,
            access_token=access_token,
            soql_query=soql_query
        )

        extracted_data[object_name] = records

        logger.info(
            "%s incremental extraction completed. Records: %s",
            object_name,
            len(records)
        )

    return extracted_data


def write_salesforce_raw_data(
    spark: Any,
    salesforce_data: dict[str, list[dict[str, Any]]],
    raw_base_path: str
) -> dict[str, Any]:
    """
    Write incremental Salesforce records as JSON Lines
    into ADLS Gen2 Raw layer.

    Each ingestion run receives a unique directory.
    """

    run_timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    ingestion_results = {}

    for object_name, records in salesforce_data.items():

        if not records:

            logger.info(
                "No new records for %s. Skipping Raw write.",
                object_name
            )

            ingestion_results[object_name] = {
                "record_count": 0,
                "target_path": None,
                "max_systemmodstamp": None,
                "status": "SKIPPED"
            }

            continue

        json_records = [
            (json.dumps(record, ensure_ascii=False),)
            for record in records
        ]

        json_df = spark.createDataFrame(
            json_records,
            schema="value STRING"
        )

        target_path = (
            f"{raw_base_path.rstrip('/')}/{object_name}/"
            f"ingestion_date={run_timestamp[:8]}/"
            f"run_id={run_timestamp}"
        )

        json_df.write \
            .format("text") \
            .mode("append") \
            .save(target_path)

        systemmodstamp_values = [
            record["SystemModstamp"]
            for record in records
            if record.get("SystemModstamp") is not None
        ]

        max_systemmodstamp = (
            max(systemmodstamp_values)
            if systemmodstamp_values
            else None
        )

        ingestion_results[object_name] = {
            "record_count": len(records),
            "target_path": target_path,
            "max_systemmodstamp": max_systemmodstamp,
            "status": "SUCCESS"
        }

        logger.info(
            "%s Raw ingestion completed. Records: %s",
            object_name,
            len(records)
        )

    return {
        "run_id": run_timestamp,
        "objects": ingestion_results,
        "total_records": sum(
            result["record_count"]
            for result in ingestion_results.values()
        )
    }


def run_salesforce_raw_ingestion(
    spark: Any,
    dbutils: Any,
    login_url: str,
    raw_base_path: str,
    api_version: str | None = None
) -> dict[str, Any]:
    """
    Execute incremental Salesforce-to-ADLS Raw ingestion.

    Watermarks are read but NOT updated here.
    They must be updated after the complete pipeline succeeds.
    """

    logger.info(
        "Salesforce incremental Raw ingestion started"
    )

    # STEP 1: Read existing watermarks.

    watermarks = get_salesforce_watermarks(spark)

    # STEP 2: Authenticate with Salesforce.

    salesforce_auth = get_salesforce_access_token(
        dbutils=dbutils,
        login_url=login_url
    )

    # STEP 3: Extract only changed records.

    salesforce_data = extract_salesforce_objects(
        salesforce_auth=salesforce_auth,
        watermarks=watermarks,
        api_version=api_version
    )

    # STEP 4: Write incremental records into ADLS Raw.

    ingestion_result = write_salesforce_raw_data(
        spark=spark,
        salesforce_data=salesforce_data,
        raw_base_path=raw_base_path
    )

    logger.info(
        "Salesforce incremental Raw ingestion completed. "
        "Total records: %s",
        ingestion_result["total_records"]
    )

    return ingestion_result
