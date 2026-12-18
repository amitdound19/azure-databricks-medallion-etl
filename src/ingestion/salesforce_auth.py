
import logging
from typing import Any

import requests

logger = logging.getLogger(__name__)


def get_salesforce_access_token(
    dbutils: Any,
    login_url: str
) -> dict[str, str]:
    """
    Retrieve Salesforce credentials from Unity Catalog
    and authenticate using OAuth Client Credentials Flow.

    Returns:
        Dictionary containing access_token and instance_url.
    """

    # Step 1: Retrieve credentials securely from Azure Key Vault
    try:
        client_id = dbutils.secrets.get(
            catalog="adb_de_project_dev",
            schema="secrets",
            key="salesforce-client-id"
        )

        client_secret = dbutils.secrets.get(
            catalog="adb_de_project_dev",
            schema="secrets",
            key="salesforce-client-secret"
        )

    except Exception:
        logger.exception(
            "Failed to retrieve Salesforce credentials from Key Vault"
        )
        raise

    if not client_id or not client_secret:
        raise ValueError("Salesforce credentials are missing")

    # Step 2: Prepare Salesforce OAuth endpoint
    token_url = (
        f"{login_url.rstrip('/')}/services/oauth2/token"
    )

    payload = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret
    }

    # Step 3: Request OAuth access token
    try:
        response = requests.post(
            token_url,
            data=payload,
            timeout=30
        )

        # Step 4: Handle Salesforce OAuth errors
        if response.status_code != 200:
            try:
                error_data = response.json()
            except ValueError:
                error_data = {
                    "error": "unknown",
                    "error_description": "Non-JSON response"
                }

            error_type = error_data.get("error", "unknown")
            error_description = error_data.get(
                "error_description",
                "No error description provided"
            )

            logger.error(
                "Salesforce OAuth failed: %s - %s",
                error_type,
                error_description
            )

            raise RuntimeError(
                f"Salesforce OAuth error: {error_type} - "
                f"{error_description}"
            )

        # Step 5: Parse successful response
        token_data = response.json()

        access_token = token_data.get("access_token")
        instance_url = token_data.get("instance_url")

        if not access_token or not instance_url:
            raise ValueError(
                "Salesforce response is missing required fields"
            )

        logger.info(
            "Salesforce authentication completed successfully"
        )

        return {
            "access_token": access_token,
            "instance_url": instance_url
        }

    except requests.exceptions.Timeout:
        logger.error("Salesforce authentication request timed out")
        raise

    except requests.exceptions.RequestException:
        logger.exception("Salesforce authentication request failed")
        raise
