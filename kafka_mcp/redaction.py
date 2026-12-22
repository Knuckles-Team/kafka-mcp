"""Take the secret values out of a Kafka Connect reply."""

import re
from typing import Any

from scion_sdk.exceptions import RefusalError

REDACTED = "[REDACTED]"
_SECRET_NAME = re.compile(
    r"password|passphrase|secret|token|credential|jaas|api[._-]?key|access[._-]?key"
    r"|private[._-]?key|auth[._-]?user[._-]?info|basic[._-]?auth|authorization"
    r"|connection[._-]?(string|ur[il])",
    re.IGNORECASE,
)


def without_secrets(reply: Any) -> Any:
    """A copy of ``reply`` with the value of every secret setting replaced."""
    if isinstance(reply, dict):
        return {
            name: REDACTED
            if isinstance(value, str) and value and _SECRET_NAME.search(str(name))
            else without_secrets(value)
            for name, value in reply.items()
        }
    if isinstance(reply, list):
        return [without_secrets(item) for item in reply]
    return reply


def refuse_redacted(config: dict[str, Any]) -> None:
    """Refuse a config that would write the redaction text over a real secret."""
    names = sorted(name for name, value in config.items() if value == REDACTED)
    if names:
        raise RefusalError(
            "REDACTED_VALUE",
            f"set the real value or a reference for: {', '.join(names)}",
        )
