"""What Apache Kafka provides to the core (SCION-CONNECTOR-CONTROL-R075.9).

Declared in typed code; the served ``connector://resources`` is derived from it.
"""

from __future__ import annotations

from scion_sdk.manifest.connector_declaration import (
    ConnectorDeclaration,
    DashboardCard,
)
from scion_sdk.manifest.connector_profile import (
    ConnectorProfile,
    ProfileExample,
    ProfilePurpose,
    ProfileSetting,
)

PROFILE = ConnectorProfile(
    sentence=(
        "Inspect and manage an Apache Kafka cluster: topics, consumer groups and lag, ACLs, "
        "messages and Kafka Connect connectors, with deletes refused until you confirm."
    ),
    asks=(
        "Which topics does the cluster have, and how many partitions does orders have?",
        "How far behind is the billing consumer group on each partition?",
        "Which Kafka Connect connectors are running, and is any of them paused or failing?",
    ),
    example=ProfileExample(
        tool="kafka_list_topics",
        arguments={},
        text="Lists the topics of the cluster; nothing is changed.",
    ),
    purposes=(
        ProfilePurpose(
            purpose="Topics",
            can_do="List, describe, create and delete topics, and read or change their configuration and partitions.",
            tools=(
                "kafka_list_topics",
                "kafka_get_topic",
                "kafka_create_topic",
                "kafka_delete_topic",
                "kafka_list_topic_configs",
                "kafka_update_topic_config",
                "kafka_update_topic_configs",
                "kafka_list_partitions",
                "kafka_get_partition",
            ),
        ),
        ProfilePurpose(
            purpose="Messages",
            can_do="Produce a record to a topic, and create, subscribe, poll, commit and delete a consumer instance.",
            tools=(
                "kafka_produce_record",
                "kafka_create_consumer",
                "kafka_subscribe_consumer",
                "kafka_consume_records",
                "kafka_commit_offsets",
                "kafka_delete_consumer",
            ),
        ),
        ProfilePurpose(
            purpose="Consumer groups and lag",
            can_do="List and describe consumer groups and their members, and see how far each group is behind.",
            tools=(
                "kafka_list_consumer_groups",
                "kafka_get_consumer_group",
                "kafka_list_consumers",
                "kafka_get_group_lag_summary",
                "kafka_get_group_lags",
            ),
        ),
        ProfilePurpose(
            purpose="Cluster and brokers",
            can_do="Read the cluster, its brokers and their configuration.",
            tools=(
                "kafka_list_clusters",
                "kafka_get_cluster",
                "kafka_cluster_id",
                "kafka_list_brokers",
                "kafka_get_broker",
                "kafka_list_broker_configs",
            ),
        ),
        ProfilePurpose(
            purpose="Access control",
            can_do="Search, create and delete ACLs.",
            tools=("kafka_*_acl", "kafka_*_acls"),
        ),
        ProfilePurpose(
            purpose="Kafka Connect",
            can_do="List, create, update, pause, resume, restart and delete connectors, and read their status, offsets and plugins.",
            tools=("kafka_connect_*",),
        ),
        ProfilePurpose(
            purpose="Direct broker access",
            can_do="Talk to the brokers directly, without the REST Proxy, to produce, consume and manage topics and groups.",
            tools=("kafka_native_*",),
        ),
        ProfilePurpose(
            purpose="Change data capture",
            can_do="Map a Debezium connector to its topics, and check consumer lag and slot health for CDC.",
            tools=("kafka_cdc_*",),
        ),
        ProfilePurpose(
            purpose="Knowledge graph",
            can_do="Load the Kafka topology or the Kafka Connect CDC topology into the knowledge graph.",
            tools=("kafka_ingest_*",),
        ),
    ),
    settings=(
        ProfileSetting(
            name="KAFKA_REST_URL",
            required=True,
            meaning="Base URL of the Kafka REST Proxy.",
            example="https://example.com:8082",
        ),
        ProfileSetting(
            name="KAFKA_TOKEN",
            required=False,
            meaning="Bearer token for the REST Proxy, if it needs one; or use KAFKA_USERNAME and KAFKA_PASSWORD.",
            example="your-token",
        ),
        ProfileSetting(
            name="KAFKA_CLUSTER_ID",
            required=False,
            meaning="Cluster to use; the first cluster found is used when unset.",
            example="abc123",
        ),
        ProfileSetting(
            name="KAFKA_CONNECT_URL",
            required=False,
            meaning="Base URL of the Kafka Connect worker; needed for the connector tools.",
            example="https://example.com:8083",
        ),
        ProfileSetting(
            name="KAFKA_BOOTSTRAP_SERVERS",
            required=False,
            meaning="Broker addresses for the direct broker tools; defaults to localhost:9092.",
            example="example.com:9092",
        ),
    ),
)

DECLARATION = ConnectorDeclaration.provides_nothing(
    title="Apache Kafka",
    dashboard=DashboardCard(
        widget_type="kafka",
        name="Kafka",
        category="Infrastructure",
        icon="waypoints",
        env_prefix="KAFKA",
    ),
    profile=PROFILE,
)
