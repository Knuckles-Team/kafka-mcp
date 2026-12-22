"""The effects that a hand-registered tool can declare."""

from mcp.types import ToolAnnotations

#: The tool changes nothing.
READ = ToolAnnotations(read_only_hint=True, destructive_hint=False)
#: The tool changes only the state of the connector's own platform.
OWN_STATE = ToolAnnotations(read_only_hint=False, destructive_hint=False)
#: The tool changes Kafka or Kafka Connect, so the host asks for an approval.
CHANGES = ToolAnnotations(read_only_hint=False, destructive_hint=True)
