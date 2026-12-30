"""Read-only, allowlisted observations. Never return raw exception messages."""

import logging
from datetime import datetime, timezone
from functools import wraps


def probe(fn):
    @wraps(fn)
    def call(*args, **kwargs):
        try:
            result = fn(*args, **kwargs)
            result.setdefault("status", "healthy")
        except Exception as exc:
            logging.warning("%s unavailable (%s)", fn.__name__, type(exc).__name__)
            result = {"status": "unavailable", "error": type(exc).__name__}
        result["observed_at"] = datetime.now(timezone.utc).isoformat()
        return result

    return call
