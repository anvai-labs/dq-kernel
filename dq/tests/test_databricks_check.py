"""`DatabricksCheck`: how it authenticates.

The timeliness it judges is held in ``test_databricks_timeliness.py``
(SPEC-026). These are the ways a client is made and the credentials it
refuses.
"""

from unittest.mock import Mock, patch

import pytest

pytest.importorskip("databricks.sdk")

from dq.engine.databricks.databricks_check import DatabricksCheck


def test_uses_unified_auth_without_a_static_token():
    with patch(
        "dq.engine.databricks.databricks_check.WorkspaceClient"
    ) as workspace_client:
        DatabricksCheck(databricks_url="https://workspace.example.com/")

    workspace_client.assert_called_once_with(host="https://workspace.example.com")


def test_preserves_explicit_token_compatibility_without_storing_it():
    with patch(
        "dq.engine.databricks.databricks_check.WorkspaceClient"
    ) as workspace_client:
        check = DatabricksCheck("secret-token", "https://workspace.example.com")

    workspace_client.assert_called_once_with(
        host="https://workspace.example.com", token="secret-token"
    )
    assert not hasattr(check, "_databricks_token")


@pytest.mark.parametrize(
    "url",
    [
        "",
        "http://workspace.example.com",
        "https:///missing-host",
        "https://user@workspace.example.com",
        "https://workspace.example.com/path",
        "https://workspace.example.com?token=secret",
        "https://workspace.example.com#fragment",
    ],
)
def test_rejects_unsafe_workspace_urls(url):
    with pytest.raises(ValueError):
        DatabricksCheck(databricks_url=url)


@pytest.mark.parametrize("token", ["", " ", "line\nbreak", "two words"])
def test_rejects_unsafe_tokens(token):
    with pytest.raises(ValueError):
        DatabricksCheck(token, "https://workspace.example.com")


def test_rejects_ambiguous_client_and_credentials():
    with pytest.raises(ValueError):
        DatabricksCheck(
            "secret-token", "https://workspace.example.com", workspace_client=Mock()
        )
