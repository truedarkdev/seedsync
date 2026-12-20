"""Preserve redaction and bounded ingress at the model producer boundary."""

from types import SimpleNamespace

import pytest

from common import breadcrumb_trace
from common.redaction import redact_sensitive_text


@pytest.mark.parametrize("secret", [
    "password", "SECRET", "someToken", "AuthInfo", "cookieName", "SeSSion", "api_key",
])
def test_one_key_classification_protects_nested_values(secret):
    revision = SimpleNamespace(value=1)
    details = {"fields": {secret: {"payload": "private-value"}, "phase": "transferring"}}
    event = breadcrumb_trace._bounded_ingress_record("model_builder", "step", details, {}, 1, revision, revision)
    assert event["details"]["fields"] == {secret: "**REDACTED**", "phase": "transferring"}


@pytest.mark.parametrize("text", [
    "-u example,private-value", "sftp://example:private-value@example.invalid",
    "password: private-value", "api_key=private-value", "private-value@example.invalid",
])
def test_diagnostic_text_preserves_all_credential_redactions(text):
    result = redact_sensitive_text(text)
    assert "**REDACTED**" in result and "private-value" not in result


def test_plain_diagnostic_identifiers_keep_their_text():
    for value in ("transfer_status", "67f9d1", "model.mixed_root", "Δ", ""):
        assert redact_sensitive_text(value) == value
