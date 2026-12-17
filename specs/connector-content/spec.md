# CONN-KAFKA-MCP-CONNECTOR-CONTENT — The connector serves its packaged content

Part: conn.data.kafka-mcp — kafka-mcp

Owner: kafka-mcp. Cross-repo IDs: `SCION-CONNECTOR-CONTROL-R071`, `SCION-CONNECTOR-CONTROL-R073`.

## Purpose and user stories

The `kafka-mcp` server serves its packaged skills, prompts and ontology to any client, with no wiring of its own. Its Kafka endpoints follow one placement rule: a non-loopback endpoint requires configured credentials, and a loopback endpoint stays anonymously available for local development.

## Why a new spec

The specs of this repository were read; none owns this capability. This spec states it for this connector only.

## Scope and interfaces

In scope: the rows of [requirements.md](requirements.md). Out of scope: the SDK modules and the engine, which own the shared capabilities.

## User Scenarios & Testing

### User Story 1 - The connector serves its packaged content (Priority: P1)

The `kafka-mcp` server serves its packaged skills, prompts and ontology to any client, with no wiring of its own.

**Acceptance Scenarios**:

1. **Given** the connector is configured, **When** the behaviour of row `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001` (default content) is exercised, **Then** `resources/list` includes `skill://` and `ontology://`; `prompts/list` includes each packaged prompt. Test: `tests/test_default_content_surfaces.py::test_default_content_surfaces`.

### User Story 2 - Auth-or-loopback for Kafka endpoints (Priority: P1)

The fleet operator relies on this behaviour of `kafka-mcp`: a non-loopback Kafka endpoint is served only with configured credentials, and a loopback endpoint stays anonymously available for local development. It is proven independently of the other stories.

**Acceptance Scenarios**:

1. **Given** the connector is configured, **When** the behaviour of row `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002` (auth-or-loopback for Kafka endpoints) is exercised, **Then** a non-loopback endpoint refuses with `KAFKA_AUTH_REQUIRED` until credentials are configured; a loopback endpoint builds anonymously. Test: `tests/test_auth_or_loopback.py::test_non_loopback_requires_credentials_and_loopback_stays_anonymous`.

### Edge Cases

- If `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001` is not met, its proving test fails: default content.

## Requirements

- **FR-001**: Default content. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001`.
- **FR-002**: Auth-or-loopback for Kafka endpoints. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002`.
- **FR-003**: Integration engineer agent: run Kafka Connect and CDC pipelines and keep them healthy. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006`.
- **FR-004**: Kafka operator agent. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007`.
- **FR-005**: Stream engineer agent: move records onto and off topics and verify delivery. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R008`.
- **FR-006**: Streaming administrator agent: keep topics, configs, ACLs and consumer lag healthy. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R009`.

## Success Criteria

- **SC-001**: `resources/list` includes `skill://` and `ontology://`; `prompts/list` includes each packaged prompt. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001`.
- **SC-002**: A non-loopback endpoint refuses with `KAFKA_AUTH_REQUIRED` until credentials are configured; a loopback endpoint builds anonymously. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002`.
- **SC-003**: The prompt `kafka-mcp-integration-engineer` is named by exactly one row that states its outcome, tools, changes, approvals and refusals. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006`.
- **SC-004**: The prompt `kafka-mcp-operator` is named by exactly one row that states its outcome, tools, changes, approvals and refusals. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007`.
- **SC-005**: The prompt `kafka-mcp-stream-engineer` is named by exactly one row that states its outcome, tools, changes, approvals and refusals. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R008`.
- **SC-006**: The prompt `kafka-mcp-streaming-administrator` is named by exactly one row that states its outcome, tools, changes, approvals and refusals. Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R009`.

## Assumptions

- The external system is reachable with operator-supplied credentials.
- The SDK and engine contracts the rows cite are at the floors declared in `pyproject.toml`.

## Traceability

| Label | Rows | Design section | Test ID | Evidence |
|---|---|---|---|---|
| FR-001 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001` | [plan.md](plan.md) | T-001 | [test-spec.md](test-spec.md) |
| FR-002 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002` | [requirements.md](requirements.md) auth-or-loopback row | T-002 | [test-spec.md](test-spec.md) |
| FR-003 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006` | [plan.md](plan.md) | T-003 | [test-spec.md](test-spec.md) |
| FR-004 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007` | [plan.md](plan.md) | T-004 | [test-spec.md](test-spec.md) |
| FR-005 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R008` | [plan.md](plan.md) | T-005 | [test-spec.md](test-spec.md) |
| FR-006 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R009` | [plan.md](plan.md) | T-006 | [test-spec.md](test-spec.md) |

## Cross-connector use cases

The kafka-mcp connector's served record classes join with the classes other fleet connectors serve through the identities below. Each competency question joins a class this connector serves with a declared core class the fleet's queries read.

### CQ-1 Which served consumer records reference a partition through the assignedPartition link?

- Join keys: the served consumer identity and the partition it references through assignedPartition.
- OWL: :Consumer :assignedPartition core:Partition.
- SHACL: every served consumer that follows assignedPartition resolves to a declared core:Partition.
- UQL: SELECT ?d ?c WHERE { ?d a kafka:Consumer ; kafka:assignedPartition ?c . ?c a core:Partition }.

### CQ-2 Which served kafka acl records reference a topic through the appliesToTopic link?

- Join keys: the served kafka acl identity and the topic it references through appliesToTopic.
- OWL: :KafkaAcl :appliesToTopic core:Topic.
- SHACL: every served kafka acl that follows appliesToTopic resolves to a declared core:Topic.
- UQL: SELECT ?d ?c WHERE { ?d a kafka:KafkaAcl ; kafka:appliesToTopic ?c . ?c a core:Topic }.

### CQ-3 Which served cdc connector records reference a topic through the cdcTracksTopic link?

- Join keys: the served cdc connector identity and the topic it references through cdcTracksTopic.
- OWL: :CdcConnector :cdcTracksTopic core:Topic.
- SHACL: every served cdc connector that follows cdcTracksTopic resolves to a declared core:Topic.
- UQL: SELECT ?d ?c WHERE { ?d a kafka:CdcConnector ; kafka:cdcTracksTopic ?c . ?c a core:Topic }.
