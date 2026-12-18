
import logging
import requests

logger = logging.getLogger(__name__)


def get_salesforce_access_token(
    dbutils,
    login_url: str
) -> dict:
    """
    Retrieve Salesforce credentials from Unity Catalog
    and authenticate using OAuth Client Credentials Flow.
    """

    # Retrieve credentials securely from Azure Key Vault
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

    if not client_id or not client_secret:
        raise ValueError("Salesforce credentials are missing")

    token_url = (
        f"{login_url.rstrip('/')}/services/oauth2/token"
    )

    payload = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret
    }

    try:
        response = requests.post(
            token_url,
            data=payload,
            timeout=30
        )

        response.raise_for_status()

        token_data = response.json()

        access_token = token_data.get("access_token")
        instance_url = token_data.get("instance_url")

        if not access_token or not instance_url:
            raise ValueError(
                "Salesforce response is missing required fields"
            )

        logger.info("Salesforce authentication successful")

        return {
            "access_token": access_token,
            "instance_url": instance_url
        }

    except requests.exceptions.RequestException:
        logger.error("Salesforce authentication request failed")
        raise
