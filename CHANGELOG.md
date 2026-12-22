# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.5.1] - 2026-12-22

The package index also has a 2.5.0. It was published on 2026-11-12 from older code under a wrong number. Use 2.5.1.

### Breaking
- Every tool that changes a topic, a record, a consumer group, an access rule or a connector needs the approval of the host. Without it the call is refused before the connector contacts Kafka. `kafka_native_consume` is one of them, because it commits the offsets of the group.
- `kafka_list_topic_configs` and `kafka_list_broker_configs` return the settings by name, each with a fixed set of fields. A value that Kafka marks as sensitive is withheld, and the reply names the setting.
- The Kafka Connect tools replace secret values in a connector config with `[REDACTED]`. A config that still holds this text is refused with `REDACTED_VALUE`.
- An endpoint that is not on the local machine needs credentials. The REST client takes `KAFKA_TOKEN`, or `KAFKA_USERNAME` with `KAFKA_PASSWORD`; the Connect client takes `KAFKA_CONNECT_TOKEN`, or `KAFKA_CONNECT_USERNAME` with `KAFKA_CONNECT_PASSWORD`. The native client has no credentials yet, so it reaches only a local broker. Without credentials the call is refused with `KAFKA_AUTH_REQUIRED`.

### Changed
- An error of the REST Proxy names the status and the address, not the reply.
- Require scion-sdk 0.16.

## [2.4.9] - 2026-12-03

### Changed
- Require scion-sdk 0.14.1. The server starts under the SDK's served-security profile and its owner-approval check.

## [2.4.8] - 2026-11-06

### Surface backfill (scion-sdk 0.9.0)
- Removed the action-routed `kafka_topics`, `kafka_partitions`, `kafka_records`, `kafka_groups`, `kafka_cluster`, `kafka_connect` and `kafka_native` tools: the REST Proxy operations are served once, as the typed `kafka_*` tools derived from the API client. Connect and native tools are now one typed tool per operation (`kafka_connect_*`, `kafka_native_*`); the native create/delete/list tools were previously lost to a name collision with the REST tools.
- Declared tool-use contracts, links, data locations and business roles (`connector_contracts.py`); replaced the single prompt with an operator prompt and three business-role agent prompts; skills name the typed tools.
- Raised `scion-sdk` to `>=0.9.0`.

## [2.4.6] - 2026-10-30

### Changed
- Require `scion-sdk>=0.6.4,<0.7.0`; `uv.lock` relocked.

## [0.10.0] - 2026-06-17

### Changed
- `ApiClientBase` internals replaced with the shared
  `agent_utilities.http.BaseApiClient` fleet base (httpx): same public
  surface (`request()` shapes, `last_etag`, constructor), now with
  rate-limit capture, bounded 429 backoff, and log redaction for free.
- Dropped the direct `requests` dependency (transport is now httpx via
  `agent-utilities`).
- Bumped `agent-utilities` pin to `>=0.47.2` — **requires unreleased
  agent-utilities (`agent_utilities.http` ships in the next release) — do
  not push until that release is on PyPI**; until then, run tests with the
  dev tree on `PYTHONPATH` and expect `uv lock` against the public index to
  fail to resolve.

## [0.1.0] - 2026-06-01
### Added
- Initial project structure and standardization
- Standardized README, AGENTS, and `.env.example`
- Copied testing and script boilerplate from gitlab-api
