from __future__ import annotations

import json
from dataclasses import dataclass

import boto3

# Module-level caches keyed by secret name / parameter name to avoid
# redundant network calls within the same driver process.
_secret_cache: dict[str, dict] = {}
_param_cache: dict[str, str] = {}


@dataclass
class DbCredentials:
    """Parsed database connection credentials."""

    host: str
    port: int
    user: str
    password: str
    database: str


def get_secret(secret_name: str) -> dict:
    """Fetch a JSON secret from AWS Secrets Manager, using a process-level cache."""
    if secret_name not in _secret_cache:
        client = boto3.client("secretsmanager")
        response = client.get_secret_value(SecretId=secret_name)
        _secret_cache[secret_name] = json.loads(response["SecretString"])
    return _secret_cache[secret_name]


def get_db_credentials(system: str, env: str = "prod") -> DbCredentials:
    """Return DbCredentials for a named system from the standard NNN secret path."""
    secret_path = f"nnn/{env}/{system}/credentials"
    data = get_secret(secret_path)
    return DbCredentials(
        host=data["host"],
        port=int(data["port"]),
        user=data["username"],
        password=data["password"],
        database=data["database"],
    )


def get_parameter(param_name: str) -> str:
    """Fetch a plain-text SSM Parameter Store value, using a process-level cache."""
    if param_name not in _param_cache:
        ssm = boto3.client("ssm")
        response = ssm.get_parameter(Name=param_name, WithDecryption=True)
        _param_cache[param_name] = response["Parameter"]["Value"]
    return _param_cache[param_name]
