
from unittest.mock import Mock, patch

from src.ingestion.api_extraction import extract_api_data


def test_salesforce_pagination():
    """
    Simulate Salesforce returning two pages of records.
    """

    first_page = {
        "totalSize": 4,
        "done": False,
        "records": [
            {"Id": "001", "Name": "ABC Company"},
            {"Id": "002", "Name": "XYZ Company"}
        ],
        "nextRecordsUrl": "/services/data/v60.0/query/next-page"
    }

    second_page = {
        "totalSize": 4,
        "done": True,
        "records": [
            {"Id": "003", "Name": "PQR Company"},
            {"Id": "004", "Name": "LMN Company"}
        ]
    }

    mock_response_1 = Mock()
    mock_response_1.json.return_value = first_page
    mock_response_1.raise_for_status.return_value = None

    mock_response_2 = Mock()
    mock_response_2.json.return_value = second_page
    mock_response_2.raise_for_status.return_value = None

    with patch(
        "src.ingestion.api_extraction.create_http_session"
    ) as mock_session_factory:

        mock_session = mock_session_factory.return_value

        mock_session.get.side_effect = [
            mock_response_1,
            mock_response_2
        ]

        mock_session.close.return_value = None

        records = extract_api_data(
            "https://example.salesforce.com/services/data/v60.0/query",
            headers={"Authorization": "Bearer test-token"}
        )

    assert len(records) == 4

    assert [record["Id"] for record in records] == [
        "001", "002", "003", "004"
    ]

    assert mock_session.get.call_count == 2

    print("Salesforce pagination test passed")
    print("Total records:", len(records))


if __name__ == "__main__":
    test_salesforce_pagination()
