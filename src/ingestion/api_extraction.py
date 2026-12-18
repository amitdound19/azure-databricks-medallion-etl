
import logging
from typing import Any
from urllib.parse import urljoin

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
    - JSON objects containing data or value
    - Salesforce records and nextRecordsUrl
    - Generic next URL pagination
    """

    session = create_http_session()
    all_records = []
    next_url = api_url

    try:
        while next_url:

            logger.info("Fetching API page: %s", next_url)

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
                    next_url = urljoin(api_url, next_page)
                else:
                    next_url = None

            else:
                raise ValueError("Unsupported JSON response format")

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
