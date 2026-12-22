"""Every served tool declares its effect, and no config reply holds a secret."""

import asyncio
import secrets

import httpx
import pytest
from fastmcp import Client
from mcp.shared.exceptions import MCPError
from scion_sdk.connector import build_server
from scion_sdk.exceptions import RefusalError

from kafka_mcp.api.api_client_connect import ConnectApi
from kafka_mcp.api_client import Api
from kafka_mcp.redaction import REDACTED, refuse_redacted, without_secrets

CHANGES = {
    "kafka_commit_offsets",
    "kafka_connect_create",
    "kafka_connect_delete",
    "kafka_connect_pause",
    "kafka_connect_restart",
    "kafka_connect_resume",
    "kafka_connect_update",
    "kafka_create_acl",
    "kafka_create_consumer",
    "kafka_create_topic",
    "kafka_delete_acls",
    "kafka_delete_consumer",
    "kafka_delete_topic",
    "kafka_native_consume",
    "kafka_native_create_topic",
    "kafka_native_delete_topic",
    "kafka_native_produce",
    "kafka_produce_record",
    "kafka_subscribe_consumer",
    "kafka_update_topic_config",
    "kafka_update_topic_configs",
}
OWN_STATE = {"kafka_ingest_catalog", "kafka_ingest_cdc_topology"}


def _server():
    return build_server("kafka_mcp", command_args=[])[1]


# spec: CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006
@pytest.mark.spec("CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006")
def test_every_tool_declares_the_effect_that_it_has() -> None:
    async def listed():
        async with Client(_server()) as client:
            return await client.list_tools()

    tools = asyncio.run(listed())
    for tool in tools:
        if tool.name in {"kafka_list_topic_configs", "kafka_list_broker_configs"}:
            assert "is_sensitive" in str(tool.output_schema)
    found: dict[tuple[bool, bool], set[str]] = {}
    for tool in tools:
        effect = (tool.annotations.read_only_hint, tool.annotations.destructive_hint)
        found.setdefault(effect, set()).add(tool.name)
    assert found.pop((False, True)) == CHANGES
    assert found.pop((False, False)) == OWN_STATE
    assert set(found) == {(True, False)}


# spec: CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006
@pytest.mark.spec("CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006")
@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("kafka_native_delete_topic", {"topic": "orders"}),
        ("kafka_connect_create", {"name": "orders", "config": {}}),
        ("kafka_native_consume", {"topic": "orders", "group": "readers"}),
    ],
)
def test_a_change_without_an_approval_is_refused(monkeypatch, tool, arguments) -> None:
    reached: list[str] = []
    for module, getter in (
        ("mcp_kafka", "get_native_client"),
        ("mcp_kafka_connect", "get_connect_client"),
    ):
        monkeypatch.setattr(
            f"kafka_mcp.mcp.{module}.{getter}", lambda: reached.append(tool)
        )

    async def call() -> None:
        async with Client(_server()) as client:
            await client.call_tool(tool, arguments)

    with pytest.raises(MCPError, match="approval_required"):
        asyncio.run(call())
    assert reached == []


# spec: CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006
@pytest.mark.spec("CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006")
def test_a_config_read_keeps_no_sensitive_value() -> None:
    hidden = secrets.token_hex(16)
    reply = {
        "data": [
            {"name": "retention.ms", "value": "60000", "is_sensitive": False},
            {"name": "marked", "value": hidden, "is_sensitive": True},
            {"name": "unmarked", "value": hidden, "added_later": hidden},
        ]
    }
    api = Api("http://proxy.test")
    api.request = lambda *_args, **_options: reply
    for entries in (
        api._list_topic_configs("orders", cluster_id="c"),
        api._list_broker_configs(1, cluster_id="c"),
    ):
        values = {name: entry.value for name, entry in entries.settings.items()}
        assert values == {"retention.ms": "60000", "marked": None, "unmarked": None}
        assert entries.withheld == ["marked", "unmarked"]
        assert hidden not in entries.model_dump_json()


# spec: CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007
@pytest.mark.spec("CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007")
@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("kafka_connect_get", {"name": "orders"}),
        ("kafka_connect_list", {"expand": "info"}),
    ],
)
def test_a_connector_read_shows_no_secret(monkeypatch, tool, arguments) -> None:
    hidden = secrets.token_hex(16)
    config = {
        "database.password": hidden,
        "connection.url": f"jdbc:postgresql://db.test/orders?password={hidden}",
        "sasl.jaas.config": hidden,
        "topic.prefix": "cdc",
    }
    body = {"name": "orders", "config": config}
    client = ConnectApi(
        "http://connect.test",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200, json={"orders": {"info": body}} if request.url.query else body
            )
        ),
    )
    monkeypatch.setattr(
        "kafka_mcp.mcp.mcp_kafka_connect.get_connect_client", lambda: client
    )

    async def call() -> str:
        async with Client(_server()) as served:
            return str(await served.call_tool(tool, arguments))

    text = asyncio.run(call())
    assert hidden not in text
    assert "cdc" in text


# spec: CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007
@pytest.mark.spec("CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007")
def test_the_redaction_text_is_never_written_back() -> None:
    config = without_secrets(
        {"database.password": secrets.token_hex(8), "tasks.max": "1"}
    )
    assert config == {"database.password": REDACTED, "tasks.max": "1"}
    with pytest.raises(RefusalError, match="database.password"):
        refuse_redacted(config)
    refuse_redacted({"database.password": secrets.token_hex(8)})
