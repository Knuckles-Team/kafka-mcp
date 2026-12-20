# CONN-KAFKA-MCP-CONNECTOR-CONTENT — Implementation tasks

Governing spec: [spec.md](spec.md). Design: [plan.md](plan.md). Rows: [requirements.md](requirements.md).

Each task line reads `- [ ] T001 [P] [US1] <ID>-R012.4 description`. Order is producer first.

- [x] T001 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R001 Default content.
- [ ] T002 [US2] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R002 Auth-or-loopback for Kafka endpoints.
- [x] T003 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R003 Serve the scion-sdk 0.16 line: move the pin, relock, and bind the test.
- [ ] T004 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.1 Regenerate the client and the served surface from the pinned upstream specs so the `ACL (v3)` group's 1 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_acl_v3_is_served` (planned).
- [ ] T005 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.2 Regenerate the client and the served surface from the pinned upstream specs so the `Broker (v3)` group's 1 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_broker_v3_is_served` (planned).
- [ ] T006 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.3 Regenerate the client and the served surface from the pinned upstream specs so the `Configs (v3)` group's 13 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_configs_v3_is_served` (planned).
- [ ] T007 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.4 Regenerate the client and the served surface from the pinned upstream specs so the `Consumer Group (v3)` group's 4 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_consumer_group_v3_is_served` (planned).
- [ ] T008 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.5 Regenerate the client and the served surface from the pinned upstream specs so the `Partition (v3)` group's 4 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_partition_v3_is_served` (planned).
- [ ] T009 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.6 Regenerate the client and the served surface from the pinned upstream specs so the `Records (v3)` group's 1 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_records_v3_is_served` (planned).
- [ ] T010 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.7 Regenerate the client and the served surface from the pinned upstream specs so the `Replica (v3)` group's 2 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_replica_v3_is_served` (planned).
- [ ] T011 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R004.8 Regenerate the client and the served surface from the pinned upstream specs so the `Topic (v3)` group's 1 operations are served; bound test `tests/test_surface_contracts.py::test_tag_group_topic_v3_is_served` (planned).
- [ ] T012 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R005 Serve the surface through the package aggregator: keep the declaration module as the re-export, keep the served surface byte-identical and bind the differential test.
- [ ] T013 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R006 Commit the narration source (docs/video/script.json + scene.json) and the scene content digest record.
- [ ] T014 [US1] CONN-KAFKA-MCP-CONNECTOR-CONTENT-R007 Bind the contract test, embed the video by release asset URL in README.md and keep the digest record in step with the sources.
