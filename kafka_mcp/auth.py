"""Identity credentials loader for the Apache Kafka clients."""

import ipaddress
import logging
from urllib.parse import urlsplit

from scion_sdk.config import setting
from scion_sdk.exceptions import AuthError

from kafka_mcp.api.api_client_connect import ConnectApi
from kafka_mcp.api.api_client_native import NativeKafkaClient
from kafka_mcp.api_client import Api

logger = logging.getLogger(__name__)


def _is_loopback(host: str) -> bool:
    """True for ``localhost``, ``127.0.0.0/8`` and ``::1``."""
    if not host:
        return False
    host = host.strip("[]").lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _url_host(url: str) -> str:
    """The hostname a REST/Connect URL points at."""
    return urlsplit(url).hostname or ""


def _bootstrap_hosts(bootstrap: str) -> list[str]:
    """The hosts of a comma-separated ``host[:port]`` bootstrap list."""
    hosts: list[str] = []
    for entry in bootstrap.split(","):
        entry = entry.strip()
        if not entry:
            continue
        if entry.startswith("["):
            hosts.append(entry.split("]")[0].lstrip("["))
        else:
            hosts.append(entry.split(":")[0])
    return hosts


def get_client() -> Api:
    """Build an authenticated Kafka REST Proxy client from the environment.

    Honors ``KAFKA_REST_URL`` (default ``http://localhost:8082``); bearer token
    via ``KAFKA_TOKEN``; optional basic auth via
    ``KAFKA_USERNAME``/``KAFKA_PASSWORD``; TLS trust through the shared
    mandatory-verification profile contract.

    Auth-or-loopback: a non-loopback ``KAFKA_REST_URL`` refuses client
    construction with ``KAFKA_AUTH_REQUIRED`` unless ``KAFKA_TOKEN`` or
    ``KAFKA_USERNAME``+``KAFKA_PASSWORD`` is configured; a loopback endpoint
    stays anonymously available for local development.
    """
    base_url = setting("KAFKA_REST_URL", "http://localhost:8082")
    token = setting("KAFKA_TOKEN", "")
    username = setting("KAFKA_USERNAME", "")
    password = setting("KAFKA_PASSWORD", "")
    tls_profile = setting("KAFKA_REST_TLS_PROFILE", "")
    tls_profile_ref = setting("KAFKA_REST_TLS_PROFILE_REF", "")

    has_credentials = bool(token or (username and password))
    if not _is_loopback(_url_host(base_url)) and not has_credentials:
        raise AuthError(
            "KAFKA_AUTH_REQUIRED: a non-loopback Kafka REST endpoint requires "
            "KAFKA_TOKEN or KAFKA_USERNAME+KAFKA_PASSWORD."
        )

    return Api(
        base_url=base_url,
        token=token or None,
        username=username or None,
        password=password or None,
        tls_profile=tls_profile or None,
        tls_profile_ref=tls_profile_ref or None,
    )


def get_native_client() -> NativeKafkaClient:
    """Build a native (direct-to-broker) Kafka client from the environment.

    Honors ``KAFKA_BOOTSTRAP_SERVERS`` (default ``localhost:9092``). Requires
    the optional ``kafka-mcp[native]`` extra at call time.

    Auth-or-loopback: the native client carries no credential surface, so a
    non-loopback ``KAFKA_BOOTSTRAP_SERVERS`` refuses with ``KAFKA_AUTH_REQUIRED``
    until an authentication path exists; a loopback broker stays anonymously
    available for local development.
    """
    bootstrap = setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    if any(not _is_loopback(host) for host in _bootstrap_hosts(bootstrap)):
        raise AuthError(
            "KAFKA_AUTH_REQUIRED: a non-loopback Kafka bootstrap endpoint has "
            "no credential surface; use a loopback broker or configure an "
            "authentication path."
        )
    return NativeKafkaClient(bootstrap_servers=bootstrap)


def get_connect_client() -> ConnectApi:
    """Build a Kafka Connect REST client from the environment.

    Honors ``KAFKA_CONNECT_URL`` (default ``http://localhost:8083``); bearer
    token via ``KAFKA_CONNECT_TOKEN``; optional basic auth via
    ``KAFKA_CONNECT_USERNAME``/``KAFKA_CONNECT_PASSWORD``; TLS trust through the
    shared mandatory-verification profile contract
    (``KAFKA_CONNECT_TLS_PROFILE``/``KAFKA_CONNECT_TLS_PROFILE_REF``).

    Auth-or-loopback: a non-loopback ``KAFKA_CONNECT_URL`` refuses client
    construction with ``KAFKA_AUTH_REQUIRED`` unless ``KAFKA_CONNECT_TOKEN`` or
    ``KAFKA_CONNECT_USERNAME``+``KAFKA_CONNECT_PASSWORD`` is configured. A loopback
    Connect endpoint stays anonymously available and keeps its loud
    unauthenticated warning, because Kafka Connect's own REST API has no
    documented built-in auth as of this writing (CA-51 deployed it
    unauthenticated, in-cluster only).
    """
    base_url = setting("KAFKA_CONNECT_URL", "http://localhost:8083")
    token = setting("KAFKA_CONNECT_TOKEN", "")
    username = setting("KAFKA_CONNECT_USERNAME", "")
    password = setting("KAFKA_CONNECT_PASSWORD", "")
    tls_profile = setting("KAFKA_CONNECT_TLS_PROFILE", "")
    tls_profile_ref = setting("KAFKA_CONNECT_TLS_PROFILE_REF", "")

    has_credentials = bool(token or (username and password))
    loopback = _is_loopback(_url_host(base_url))
    if not loopback and not has_credentials:
        raise AuthError(
            "KAFKA_AUTH_REQUIRED: a non-loopback Kafka Connect endpoint requires "
            "KAFKA_CONNECT_TOKEN or KAFKA_CONNECT_USERNAME+KAFKA_CONNECT_PASSWORD."
        )
    if loopback and not has_credentials:
        logger.warning(
            "kafka-mcp: KAFKA_CONNECT_URL=%s has no credential configured "
            "(KAFKA_CONNECT_TOKEN / KAFKA_CONNECT_USERNAME+PASSWORD) — "
            "connecting UNAUTHENTICATED. Kafka Connect's REST API has no "
            "documented built-in auth; this is expected only behind a "
            "trusted network boundary (e.g. in-cluster).",
            base_url,
        )

    return ConnectApi(
        base_url=base_url,
        token=token or None,
        username=username or None,
        password=password or None,
        tls_profile=tls_profile or None,
        tls_profile_ref=tls_profile_ref or None,
    )
