"""Auth-or-loopback gate for the Kafka REST, Connect and native clients.

Row ``CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002``: a non-loopback endpoint refuses
client construction with ``KAFKA_AUTH_REQUIRED`` until credentials are
configured; a loopback endpoint builds anonymously.
"""

import pytest
from scion_sdk.exceptions import AuthError

from kafka_mcp import auth


def _clear_kafka_env(monkeypatch):
    for key in (
        "KAFKA_REST_URL",
        "KAFKA_TOKEN",
        "KAFKA_USERNAME",
        "KAFKA_PASSWORD",
        "KAFKA_CONNECT_URL",
        "KAFKA_CONNECT_TOKEN",
        "KAFKA_CONNECT_USERNAME",
        "KAFKA_CONNECT_PASSWORD",
        "KAFKA_BOOTSTRAP_SERVERS",
    ):
        monkeypatch.delenv(key, raising=False)


@pytest.mark.spec("CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002")
def test_non_loopback_requires_credentials_and_loopback_stays_anonymous(monkeypatch):
    _clear_kafka_env(monkeypatch)

    # --- REST Proxy -------------------------------------------------------
    # A non-loopback REST URL without credentials refuses with the typed code.
    monkeypatch.setenv("KAFKA_REST_URL", "http://kafka.example.com:8082")
    with pytest.raises(AuthError, match="KAFKA_AUTH_REQUIRED"):
        auth.get_client()

    # A non-loopback REST URL with a bearer token builds the client.
    monkeypatch.setenv("KAFKA_TOKEN", "tok")
    assert auth.get_client() is not None
    monkeypatch.delenv("KAFKA_TOKEN")

    # A loopback REST URL stays anonymously available.
    monkeypatch.setenv("KAFKA_REST_URL", "http://localhost:8082")
    assert auth.get_client() is not None

    # --- Connect ----------------------------------------------------------
    # A non-loopback Connect URL without credentials refuses.
    monkeypatch.setenv("KAFKA_CONNECT_URL", "http://connect.example.com:8083")
    with pytest.raises(AuthError, match="KAFKA_AUTH_REQUIRED"):
        auth.get_connect_client()

    # A non-loopback Connect URL with basic auth builds the client.
    monkeypatch.setenv("KAFKA_CONNECT_USERNAME", "user")
    monkeypatch.setenv("KAFKA_CONNECT_PASSWORD", "pass")
    assert auth.get_connect_client() is not None
    monkeypatch.delenv("KAFKA_CONNECT_USERNAME")
    monkeypatch.delenv("KAFKA_CONNECT_PASSWORD")

    # A loopback Connect URL stays anonymously available.
    monkeypatch.setenv("KAFKA_CONNECT_URL", "http://127.0.0.1:8083")
    assert auth.get_connect_client() is not None

    # --- Native (no credential surface) ----------------------------------
    # A non-loopback bootstrap refuses: the native client has no credentials.
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.example.com:9092")
    with pytest.raises(AuthError, match="KAFKA_AUTH_REQUIRED"):
        auth.get_native_client()

    # A loopback bootstrap stays anonymously available.
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    assert auth.get_native_client() is not None

    # A loopback IPv6 bootstrap stays anonymously available.
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "[::1]:9092")
    assert auth.get_native_client() is not None
