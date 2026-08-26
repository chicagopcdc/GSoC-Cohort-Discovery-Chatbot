"""One place for how this backend talks to OpenAI.

The SDK defaults to a 600 second read timeout, and a connection left half-open
(a laptop sleeping, a network switching) can outlast even that. `/v2/chat` is a
synchronous endpoint served from uvicorn's bounded worker pool, so a handful of
calls stuck that way stops the service answering at all rather than failing one
request -- a backend left running overnight was found unresponsive with the CPU
idle, and a clean restart answered the same question in nine seconds.

GuppyClient already caps its own calls; this puts model and embedding calls
under the same discipline.
"""

from __future__ import annotations

import os
from typing import Any

DEFAULT_TIMEOUT = 60.0
DEFAULT_MAX_RETRIES = 2

_TIMEOUT_ENV = "OPENAI_TIMEOUT"
_RETRIES_ENV = "OPENAI_MAX_RETRIES"


def _positive_float(name: str, default: float) -> float:
    """Read a positive float from the environment, or fall back to `default`.

    A malformed value falls back rather than raising: the setting exists to
    bound hangs, so a typo must not stop the service from starting at all.
    """
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = float(raw.strip())
    except (AttributeError, TypeError, ValueError):
        return default
    return value if value > 0 else default


def _non_negative_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw.strip())
    except (AttributeError, TypeError, ValueError):
        return default
    return value if value >= 0 else default


def build_openai_client(**overrides: Any):
    """An OpenAI client that cannot hang indefinitely.

    Keyword arguments win over the environment, so a caller with its own budget
    (a long batch job, a test) can still say so.
    """
    from openai import OpenAI

    settings: dict = {
        "timeout": _positive_float(_TIMEOUT_ENV, DEFAULT_TIMEOUT),
        "max_retries": _non_negative_int(_RETRIES_ENV, DEFAULT_MAX_RETRIES),
    }
    settings.update(overrides)
    return OpenAI(**settings)
