# CONN-KAFKA-MCP-CONNECTOR-CONTENT — Test specification

Governing spec: [spec.md](spec.md).

| Test ID | Requirement | Proving test | Expected observation |
|---|---|---|---|
| T-001 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001` | `tests/test_default_content_surfaces.py`, `tests/test_ontology_one_schema.py` | The listings include the packaged skills, ontology and prompts. |
| T-002 | `CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002` | `tests/test_auth_or_loopback.py::test_non_loopback_requires_credentials_and_loopback_stays_anonymous` (planned) | A non-loopback endpoint refuses with `KAFKA_AUTH_REQUIRED` until credentials are configured; a loopback endpoint builds anonymously. |
