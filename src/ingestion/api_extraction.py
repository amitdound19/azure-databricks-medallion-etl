
import logging
from typing import Any
from urllib.parse import urljoin, urlsplit

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


logger = logging.getLogger(__name__)


def create_http_session() -> requests.Session:
    """Create an HTTP session with retry handling."""

    retry_strategy = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session


def extract_api_data(
    api_url: str,
    headers: dict[str, str] | None = None,
    timeout: int = 30
) -> list[dict[str, Any]]:
    """
    Extract all records from a paginated REST API.

    Supports:
    - JSON arrays
    - JSON objects containing records, data or value
    - Salesforce nextRecordsUrl pagination
    - Generic next URL pagination
    """

    session = create_http_session()
    all_records: list[dict[str, Any]] = []
    next_url: str | None = api_url
    visited_urls: set[str] = set()

    initial_parts = urlsplit(api_url)

    if initial_parts.scheme != "https" or not initial_parts.netloc:
        session.close()
        raise ValueError("API URL must use HTTPS")

    try:
        while next_url:

            # Prevent infinite pagination loops
            if next_url in visited_urls:
                raise ValueError("Repeated pagination URL detected")

            visited_urls.add(next_url)

            # Prevent sending credentials to another host
            current_parts = urlsplit(next_url)

            if (
                current_parts.scheme != "https"
                or current_parts.netloc != initial_parts.netloc
            ):
                raise ValueError(
                    "Pagination URL must use the original HTTPS host"
                )

            logger.info("Fetching API page")

            response = session.get(
                next_url,
                headers=headers,
                timeout=timeout
            )

            response.raise_for_status()

            json_data = response.json()

            if isinstance(json_data, list):
                records = json_data
                next_url = None

            elif isinstance(json_data, dict):

                if isinstance(json_data.get("records"), list):
                    records = json_data["records"]

                elif isinstance(json_data.get("data"), list):
                    records = json_data["data"]

                elif isinstance(json_data.get("value"), list):
                    records = json_data["value"]

                else:
                    raise ValueError(
                        "API response does not contain a supported record array"
                    )

                next_page = (
                    json_data.get("nextRecordsUrl")
                    or json_data.get("next")
                )

                if next_page:
                    next_url = urljoin(response.url, next_page)
                else:
                    next_url = None

            else:
                raise ValueError("Unsupported JSON response format")

            if not all(isinstance(record, dict) for record in records):
                raise ValueError("API records must be JSON objects")

            all_records.extend(records)

            logger.info(
                "Page records: %s | Total records: %s",
                len(records),
                len(all_records)
            )

        logger.info(
            "API extraction completed. Total records: %s",
            len(all_records)
        )

        return all_records

    except requests.exceptions.RequestException:
        logger.exception("API request failed")
        raise

    except ValueError:
        logger.exception("Invalid API response")
        raise

    finally:
        session.close()


def extract_salesforce_records(
    instance_url: str,
    api_version: str,
    access_token: str,
    soql_query: str,
    timeout: int = 30
) -> list[dict[str, Any]]:
    """
    Execute a Salesforce SOQL query and extract all records,
    including records from subsequent pagination pages.
    """

    if not access_token:
        raise ValueError("Salesforce access token is missing")

    if not api_version:
        raise ValueError("Salesforce API version is missing")

    if not soql_query.strip():
        raise ValueError("SOQL query cannot be empty")

    instance_parts = urlsplit(instance_url)

    if (
        instance_parts.scheme != "https"
        or not instance_parts.netloc
        or instance_parts.path not in ("", "/")
        or instance_parts.query
        or instance_parts.fragment
    ):
        raise ValueError("Invalid Salesforce instance URL")

    query_url = (
        f"{instance_url.rstrip('/')}"
        f"/services/data/v{api_version}/query/"
    )

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json"
    }

    # Encode SOQL safely as a query parameter
    prepared_request = requests.Request(
        "GET",
        query_url,
        params={"q": soql_query}
    ).prepare()

    logger.info("Starting Salesforce SOQL extraction")

    records = extract_api_data(
        api_url=prepared_request.url,
        headers=headers,
        timeout=timeout
    )

    logger.info(
        "Salesforce extraction completed. Total records: %s",
        len(records)
    )

    return records
