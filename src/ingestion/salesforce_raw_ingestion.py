
import json
import logging
from datetime import datetime, timezone
from typing import Any

import requests

from src.ingestion.salesforce_auth import get_salesforce_access_token
from src.ingestion.api_extraction import extract_salesforce_records


logger = logging.getLogger(__name__)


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


def extract_salesforce_objects(
    salesforce_auth: dict[str, str],
    api_version: str | None = None
) -> dict[str, list[dict[str, Any]]]:
    """Extract Account, Contact and Opportunity records."""

    instance_url = salesforce_auth["instance_url"]
    access_token = salesforce_auth["access_token"]

    if api_version is None:
        api_version = get_salesforce_api_version(
            instance_url,
            access_token
        )

    extracted_data = {}

    for object_name, soql_query in SALESFORCE_QUERIES.items():

        logger.info("Starting extraction for %s", object_name)

        records = extract_salesforce_records(
            instance_url=instance_url,
            api_version=api_version,
            access_token=access_token,
            soql_query=soql_query
        )

        extracted_data[object_name] = records

        logger.info(
            "%s extraction completed. Records: %s",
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
    Write original Salesforce records as JSON Lines
    into the ADLS Gen2 Raw layer.

    Each ingestion run receives a unique directory.
    """

    run_timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    ingestion_results = {}

    for object_name, records in salesforce_data.items():

        if not records:
            logger.warning(
                "No records received for %s. Skipping write.",
                object_name
            )
            ingestion_results[object_name] = {
                "record_count": 0,
                "status": "SKIPPED"
            }
            continue

        # Preserve the original Salesforce response fields.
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

        # Fail instead of overwriting an existing ingestion.
        json_df.write \
            .format("text") \
            .mode("errorifexists") \
            .save(target_path)

        ingestion_results[object_name] = {
            "record_count": len(records),
            "target_path": target_path,
            "status": "SUCCESS"
        }

        logger.info(
            "%s raw ingestion completed. Records: %s",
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
    Execute the complete Salesforce-to-ADLS Raw ingestion.
    """

    logger.info("Salesforce Raw ingestion started")

    # Step 1: Authenticate securely using Unity Catalog secrets.
    salesforce_auth = get_salesforce_access_token(
        dbutils=dbutils,
        login_url=login_url
    )

    # Step 2: Extract Salesforce objects.
    salesforce_data = extract_salesforce_objects(
        salesforce_auth=salesforce_auth,
        api_version=api_version
    )

    # Step 3: Write original records to ADLS Gen2.
    ingestion_result = write_salesforce_raw_data(
        spark=spark,
        salesforce_data=salesforce_data,
        raw_base_path=raw_base_path
    )

    logger.info(
        "Salesforce Raw ingestion completed. Total records: %s",
        ingestion_result["total_records"]
    )

    return ingestion_result
