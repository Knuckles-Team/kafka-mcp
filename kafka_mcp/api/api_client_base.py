"""Shared HTTP base client for the Apache Kafka REST Proxy API wrapper."""

from __future__ import annotations

import json as _json
from base64 import b64encode
from typing import Any

import httpx
from scion_sdk.tls.resolve import resolve_tls_profile


class ApiClientBase:
    """Thin wrapper over httpx with token / basic-auth support.

    The Confluent REST Proxy v3 API speaks JSON, but callers may pass an
    explicit ``content_type``/``accept`` (e.g. the versioned
    ``application/vnd.kafka.json.v2+json`` media types used by the v2
    consumer/producer endpoints) so this base never forces a single media
    type on every payload.
    """

    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        username: str | None = None,
        password: str | None = None,
        tls_profile: str | None = None,
        tls_profile_ref: str | None = None,
        transport: httpx.BaseTransport | None = None,
    ):
        self.base_url = base_url.rstrip("/") + "/"
        self.token = token
        self.username = username
        self.password = password
        self.last_etag: str | None = None

        # Store credentials securely; build headers per-request to avoid logging.
        self._token = token
        self._basic_creds = (username, password) if (username and password) else None

        resolved = resolve_tls_profile(
            "kafka-rest",
            profile_name=tls_profile,
            profile_ref=tls_profile_ref,
        )

        self._client = httpx.Client(
            base_url=self.base_url,
            transport=transport,
            timeout=30,
            **resolved.httpx_kwargs(),
        )

    def request(
        self,
        method: str,
        endpoint: str,
        params: dict[str, Any] | None = None,
        data: Any | None = None,
        json: Any | None = None,
        content_type: str | None = None,
        accept: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        """Perform an HTTP request and return parsed JSON, or raw text.

        Returns a dict when the response is JSON, otherwise
        ``{"status": "success", "text": <body>}``. Raises on HTTP >= 400.
        """
        if endpoint.startswith("http"):
            url = endpoint
        else:
            url = endpoint.lstrip("/")

        req_headers: dict[str, str] = dict(headers or {})
        if accept:
            req_headers["Accept"] = accept

        # Build Authorization header from stored credentials (not logged).
        if self._token:
            req_headers["Authorization"] = f"Bearer {self._token}"
        elif self._basic_creds:
            user, pwd = self._basic_creds
            basic = b64encode(f"{user}:{pwd}".encode()).decode()
            req_headers["Authorization"] = f"Basic {basic}"

        content: bytes | None = None
        if json is not None:
            content = _json.dumps(json).encode()
            req_headers["Content-Type"] = content_type or "application/json"
            data = None
        elif content_type:
            req_headers["Content-Type"] = content_type

        response = self._client.request(
            method,
            url,
            params=params,
            data=data,
            content=content,
            headers=req_headers or None,
        )

        self.last_etag = response.headers.get("etag")

        status_code = response.status_code
        if status_code >= 400:
            # Sanitize URL before logging to avoid exposing secrets
            from urllib.parse import urlparse

            _safe_url = urlparse(url)
            raise Exception(f"API error: {status_code} on {_safe_url.geturl()}")

        if status_code == 204 or not response.text.strip():
            return {"status": "success"}

        try:
            return response.json()
        except ValueError:
            return {"status": "success", "text": response.text}
