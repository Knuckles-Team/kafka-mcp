"""Pydantic models for Apache Kafka operations."""

from typing import Any

from pydantic import BaseModel, Field


class TopicSpec(BaseModel):
    """A Kafka topic to create or address."""

    topic: str = Field(description="Topic name.")
    partitions_count: int = Field(
        default=1, description="Number of partitions for the topic."
    )
    replication_factor: int = Field(
        default=1, description="Replication factor for the topic."
    )
    configs: dict[str, Any] = Field(
        default_factory=dict,
        description="Optional topic config overrides, e.g. {'retention.ms': '60000'}.",
    )


class ProduceRecord(BaseModel):
    """A record to produce to a Kafka topic."""

    topic: str = Field(description="Destination topic name.")
    value: Any = Field(description="Record value payload.")
    key: Any = Field(default=None, description="Optional record key.")
    value_format: str = Field(
        default="JSON",
        description="Value format: STRING, JSON, BINARY, AVRO, JSONSCHEMA, PROTOBUF.",
    )


class ConfigEntry(BaseModel):
    """One configuration entry of a topic or a broker."""

    value: str | None = Field(
        default=None,
        description="Value of the setting; empty when Kafka marks it as sensitive.",
    )
    is_default: bool | None = Field(default=None, description="The default applies.")
    is_read_only: bool | None = Field(default=None, description="It cannot be changed.")
    is_sensitive: bool = Field(description="Kafka marks the value as sensitive.")
    source: str | None = Field(default=None, description="Where the value is set.")


class ConfigEntries(BaseModel):
    """The configuration entries of a topic or a broker."""

    settings: dict[str, ConfigEntry] = Field(description="The entries by name.")
    withheld: list[str] = Field(
        description="Names of the settings whose value is not returned."
    )

    @classmethod
    def from_reply(cls, reply: Any) -> "ConfigEntries":
        """Take the fixed fields; a value is kept only when it is not sensitive."""
        items = reply.get("data") if isinstance(reply, dict) else None
        settings = {}
        for item in items or []:
            sensitive = item.get("is_sensitive") is not False
            value = item.get("value")
            settings[item["name"]] = ConfigEntry(
                value=None if sensitive or value is None else str(value),
                is_default=item.get("is_default"),
                is_read_only=item.get("is_read_only"),
                is_sensitive=sensitive,
                source=item.get("source"),
            )
        withheld = sorted(n for n, entry in settings.items() if entry.is_sensitive)
        return cls(settings=settings, withheld=withheld)
