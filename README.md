# Apache Kafka

[Pages](https://knuckles-team.github.io/kafka-mcp/) | [Canopy](https://knuckles-team.github.io/architecture/#repo=kafka-mcp) | [Organization](https://knuckles-team.github.io/)

[![PyPI](https://img.shields.io/pypi/v/kafka-mcp)](https://pypi.org/project/kafka-mcp/) [![License](https://img.shields.io/pypi/l/kafka-mcp)](LICENSE) [![CI](https://github.com/Knuckles-Team/kafka-mcp/actions/workflows/connector.yml/badge.svg)](https://github.com/Knuckles-Team/kafka-mcp/actions/workflows/connector.yml)

Inspect and manage an Apache Kafka cluster: topics, consumer groups and lag, ACLs, messages and Kafka Connect connectors, with deletes refused until you confirm.

## What you can ask

- Which topics does the cluster have, and how many partitions does orders have?
- How far behind is the billing consumer group on each partition?
- Which Kafka Connect connectors are running, and is any of them paused or failing?

## Use it through Arbora

```bash
arbora plugin install --harness <harness>
```

`<harness>` is one of `claude-code`, `opencode`, `codex`, `grok`. Then ask your harness to find the tools: `find(intent="Apache Kafka tools")`. Arbora serves this connector as the fleet server `kafka-mcp`.

If `find` does not list the tools, the connector is not enabled in your Arbora yet. Ask the operator of your Arbora to enable `kafka-mcp`, or start it yourself as below.

Without Arbora, install the package and start the server yourself:

```bash
pip install kafka-mcp
KAFKA_REST_URL=https://example.com:8082 kafka-mcp --transport stdio
```

## Example

Lists the topics of the cluster; nothing is changed.

```python
act(
    op="fleet.call",
    params={
        "server": "kafka-mcp",
        "tool": "kafka_list_topics",
        "arguments": {},
    },
)
```

## Tools by purpose

51 tools; 28 only read and change nothing. The last column names every tool that changes or removes data.

| Purpose | What you can do | Tools that change or remove data |
|---|---|---|
| Topics | List, describe, create and delete topics, and read or change their configuration and partitions. | `kafka_create_topic`, `kafka_delete_topic`, `kafka_update_topic_config`, `kafka_update_topic_configs` |
| Messages | Produce a record to a topic, and create, subscribe, poll, commit and delete a consumer instance. | `kafka_commit_offsets`, `kafka_create_consumer`, `kafka_delete_consumer`, `kafka_produce_record`, `kafka_subscribe_consumer` |
| Consumer groups and lag | List and describe consumer groups and their members, and see how far each group is behind. | none |
| Cluster and brokers | Read the cluster, its brokers and their configuration. | none |
| Access control | Search, create and delete ACLs. | `kafka_create_acl`, `kafka_delete_acls` |
| Kafka Connect | List, create, update, pause, resume, restart and delete connectors, and read their status, offsets and plugins. | `kafka_connect_create`, `kafka_connect_delete`, `kafka_connect_pause`, `kafka_connect_restart`, `kafka_connect_resume`, `kafka_connect_update` |
| Direct broker access | Talk to the brokers directly, without the REST Proxy, to produce, consume and manage topics and groups. | `kafka_native_consume`, `kafka_native_create_topic`, `kafka_native_delete_topic`, `kafka_native_produce` |
| Change data capture | Map a Debezium connector to its topics, and check consumer lag and slot health for CDC. | none |
| Knowledge graph | Load the Kafka topology or the Kafka Connect CDC topology into the knowledge graph. | `kafka_ingest_catalog`, `kafka_ingest_cdc_topology` |

## Settings

| Setting | Required | What it does |
|---|---|---|
| `KAFKA_REST_URL` | yes | Base URL of the Kafka REST Proxy. |
| `KAFKA_TOKEN` | no | Bearer token for the REST Proxy, if it needs one; or use KAFKA_USERNAME and KAFKA_PASSWORD. |
| `KAFKA_CLUSTER_ID` | no | Cluster to use; the first cluster found is used when unset. |
| `KAFKA_CONNECT_URL` | no | Base URL of the Kafka Connect worker; needed for the connector tools. |
| `KAFKA_BOOTSTRAP_SERVERS` | no | Broker addresses for the direct broker tools; defaults to localhost:9092. |

Transport, port, TLS profile and telemetry settings that every connector shares come from the SDK (`SCION_*` and `MCP_*`; see the scion-sdk documentation). Secrets are never written to logs.

## Development

```bash
scripts/bootstrap.sh
uv run pytest
```

Architecture and the full environment-variable reference are in [`docs/`](docs/).

## License

MIT. See [LICENSE](LICENSE).
