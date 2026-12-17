# CONN-KAFKA-MCP-CONNECTOR-CONTENT — Implementation plan

Governing spec: [spec.md](spec.md). Rows: [requirements.md](requirements.md).

## Summary

`pyproject.toml` declares `kafka-mcp` as the connector identity. `create_mcp_server` resolves the packaged content of `kafka_mcp` from it.

## Technical Context

- **Language/Version**: Python 3.14 (floor 3.12)
- **Primary Dependencies**: scion-sdk, fastmcp
- **Storage**: N/A; the connector stores nothing
- **Testing**: pytest; the proof level each row names
- **Target Platform**: Linux containers
- **Project Type**: connector (MCP server)
- **Performance Goals**: N/A
- **Constraints**: one tool per API operation; shared capabilities come from the SDK
- **Scale/Scope**: 1 rows

## Constitution Check

- One owner per concept: pass. The connector owns one external system's calls, mappings and tools only.
- Connectors depend on the SDK and are called through arbora: pass.
- No ratchets: pass. The rows add no suppression.

## Project Structure

```text
pyproject.toml  existing
tests/test_default_content_surfaces.py  existing
```

## Phase 0: Research

No unknowns. Each row names the code it touches.

## Phase 1: Design

The rows are delivered in place; the design is the caller chain below.

## Phase 2: Task approach

`tasks.md` holds one task line per row, producer first.

## Complexity Tracking

None. The constitution check passed.

## Build contract

The repository pre-commit hooks apply: `ruff-format`, `connector-standard`, `secrets`, `tests-fast`. Each row names its proving test. No suppression and no duplicate implementation.

## Production caller chain

1. `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001`: the kafka-mcp console script (kafka_mcp.mcp_server:mcp_server, kafka_mcp/mcp_server.py:94) calls get_mcp_instance (mcp_server.py:36), whose scion_sdk.connector.build_server loads kafka_mcp:connector (kafka_mcp/__init__.py:90) and serves the packaged skills, ontology and prompts.
2. `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006`: MCP `prompts/list` -> `kafka_mcp/prompts/kafka-mcp-integration-engineer.json` served by the SDK from the package.
3. `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007`: MCP `prompts/list` -> `kafka_mcp/prompts/kafka-mcp-operator.json` served by the SDK from the package.
4. `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R008`: MCP `prompts/list` -> `kafka_mcp/prompts/kafka-mcp-stream-engineer.json` served by the SDK from the package.
5. `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R009`: MCP `prompts/list` -> `kafka_mcp/prompts/kafka-mcp-streaming-administrator.json` served by the SDK from the package.

## Cross-repo seams

none. The cited owner rows are library capabilities the connector calls in process; spec.md names them.
