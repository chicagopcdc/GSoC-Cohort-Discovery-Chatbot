import sys
from pathlib import Path

import pytest


def _find_upwards(relative: str) -> Path:
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / relative
        if candidate.exists():
            return candidate
    raise FileNotFoundError(f"could not find {relative} above {here}")


_SERVICES = _find_upwards("backend/services")
if str(_SERVICES.parent) not in sys.path:
    sys.path.insert(0, str(_SERVICES.parent))

from services.openai_client import DEFAULT_MAX_RETRIES, DEFAULT_TIMEOUT, build_openai_client


@pytest.fixture(autouse=True)
def _fake_key(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("OPENAI_TIMEOUT", raising=False)
    monkeypatch.delenv("OPENAI_MAX_RETRIES", raising=False)


def test_a_call_cannot_hang_past_the_default_timeout():
    """The SDK default is a 600s read timeout, and a half-open connection can
    outlast even that. /v2/chat is served from a bounded worker pool, so hung
    calls take the whole service down rather than failing one request."""
    client = build_openai_client()

    assert client.timeout == DEFAULT_TIMEOUT
    assert client.max_retries == DEFAULT_MAX_RETRIES
    assert DEFAULT_TIMEOUT < 600


def test_timeout_and_retries_come_from_the_environment(monkeypatch):
    monkeypatch.setenv("OPENAI_TIMEOUT", "12.5")
    monkeypatch.setenv("OPENAI_MAX_RETRIES", "0")

    client = build_openai_client()

    assert client.timeout == 12.5
    assert client.max_retries == 0


@pytest.mark.parametrize("bad", ["", "  ", "abc", "-1", "0"])
def test_an_unusable_timeout_falls_back_instead_of_failing_startup(monkeypatch, bad):
    """A typo in the environment must not leave the service unable to build a
    client at all; the point of the setting is to bound hangs, not to gate boot."""
    monkeypatch.setenv("OPENAI_TIMEOUT", bad)

    assert build_openai_client().timeout == DEFAULT_TIMEOUT


def test_callers_can_still_override():
    assert build_openai_client(timeout=5.0).timeout == 5.0
