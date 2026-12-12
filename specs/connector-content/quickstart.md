# CONN-KAFKA-MCP-CONNECTOR-CONTENT — Quickstart

Governing spec: [spec.md](spec.md).

## Scenario: the served surface accounts for the measured Kafka universe

Rows: `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004` to
`CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.8`.

```bash
pytest tests/test_surface_contracts.py
```

Expected: every test passes (planned: the regenerating change adds
`tests/test_surface_contracts.py`; the scenario is red until then). The
client's `(verb, path)` set covers the measured Kafka REST Proxy v2 +
Confluent Admin API v3 universe, every operation is served by exactly
one typed tool with its contract, link and location, and a second
generation pass is byte-identical to the committed surface.
