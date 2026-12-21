"""Google credentials from a service account key held in an environment variable"""

import base64
import os
import tempfile


def use_service_account_key_from_environment() -> None:
    """Point Application Default Credentials at the key that
    `PIPELINES_SERVICE_ACCOUNT_KEY_BASE64` holds, if it is set

    Dagster+ Serverless can't mount a key file, and dbt, gcsfs, BigQuery and
    dcp-tools all read Application Default Credentials.
    """
    encoded_key = os.environ.get("PIPELINES_SERVICE_ACCOUNT_KEY_BASE64")
    if not encoded_key:
        return
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as key_file:
        key_file.write(base64.b64decode(encoded_key))
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_file.name
