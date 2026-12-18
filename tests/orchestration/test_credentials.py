import base64
import os
import tempfile
from pathlib import Path

import pytest

from dfo_pipelines.orchestration.credentials import (
    use_service_account_key_from_environment,
)


def test_key_is_written_to_the_application_default_credentials_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Test a set key is decoded into the file GOOGLE_APPLICATION_CREDENTIALS names"""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/your/own/key.json")
    key = b'{"type": "service_account"}'
    monkeypatch.setenv(
        "PIPELINES_SERVICE_ACCOUNT_KEY_BASE64", base64.b64encode(key).decode()
    )

    use_service_account_key_from_environment()

    assert Path(os.environ["GOOGLE_APPLICATION_CREDENTIALS"]).read_bytes() == key


def test_unset_key_leaves_the_application_default_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test an unset key leaves GOOGLE_APPLICATION_CREDENTIALS as it was"""
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/your/own/key.json")
    monkeypatch.delenv("PIPELINES_SERVICE_ACCOUNT_KEY_BASE64", raising=False)

    use_service_account_key_from_environment()

    assert os.environ["GOOGLE_APPLICATION_CREDENTIALS"] == "/your/own/key.json"
