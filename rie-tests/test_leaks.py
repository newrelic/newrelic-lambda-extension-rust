"""No secret reaches the logs. A recognizable license key, TRACE logging and every way a backend can
misbehave (the leak matrix): the key, its URL (path + query) and proxy credentials must never be printed."""
import pytest

from conftest import Rie

SENTINEL = "a1b2c3d4e5f60718293a4b5c6d7e8f90SENTNRAL"  # 40 chars, easy to grep
PROXY_SECRET = "proxysecret"
BASE = {
    "NEW_RELIC_LICENSE_KEY": SENTINEL,
    "NEW_RELIC_EXTENSION_LOG_LEVEL": "trace",
    "NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_THRESHOLD": "1000",  # keep sending: the breaker would hide the failures
    "NEW_RELIC_APM_HANDSHAKE_TIMEOUT_SECS": "1",
}
ERRORS = [500, 401, 429, "reset", "nonjson", "wrongshape", "echo", "redirect"]
MATRIX = {
    # kind: (container options, modes to cycle through, extra invoke arguments)
    "handshake": ({"env": BASE, "warmup": False}, ERRORS + ["hang"], {}),
    "collector": ({"env": BASE}, [500, 401, "reset", "nonjson", "echo", "redirect"], {}),
    "metric": ({"env": BASE}, [500, 429, "reset", "nonjson", "echo", "redirect"], {"report": True}),
    "log": ({"env": BASE}, [500, "reset", "echo", "redirect"], {}),
    "telemetry": ({"env": {**BASE, "NEW_RELIC_APM_LAMBDA_MODE": "false"}, "warmup": False}, [500, "reset", "echo"], {}),
}


def leaking_lines(logs: str) -> list[str]:
    """Distinct log lines (shortened) that show the key, a key-bearing URL query or proxy credentials."""
    seen: list[str] = []
    for line in logs.splitlines():
        if any(secret in line for secret in (SENTINEL, PROXY_SECRET, "license_key=")):
            short = line[:200]
            if short not in seen:
                seen.append(short)
    return seen


def assert_no_secret_in_logs(logs: str) -> None:
    leaks = leaking_lines(logs)
    assert not leaks, f"{len(leaks)} log line(s) leak a secret:\n" + "\n".join(leaks[:6])


@pytest.mark.parametrize("rie,kind", [(opts, kind) for kind, (opts, _, _) in MATRIX.items()],
                         indirect=["rie"], ids=list(MATRIX))
def test_no_secret_is_logged_when_the_backend_misbehaves(rie: Rie, kind: str) -> None:
    _, modes, invoke_args = MATRIX[kind]
    for mode in modes:
        rie.mode(**{kind: mode})
        rie.invoke(**invoke_args)
        rie.invoke(**invoke_args)
    rie.mode(**{kind: 200 if kind in ("handshake", "collector") else 202})
    rie.invoke(**invoke_args)
    rie.stop()  # the shutdown path logs too

    assert any(r["key"] for r in rie.persisted()), "the extension did use the key: this is not a vacuous pass"
    assert_no_secret_in_logs(rie.logs())


@pytest.mark.parametrize("rie", [{"env": {**BASE, "NEW_RELIC_LAMBDA_EXTENSION_PROXY": f"http://proxyuser:{PROXY_SECRET}@127.0.0.1:9"},
                                   "warmup": False}], indirect=True)
def test_proxy_credentials_and_key_stay_out_of_the_logs_when_a_proxy_is_configured(rie: Rie) -> None:
    for _ in range(3):
        rie.invoke()
    rie.stop()
    assert_no_secret_in_logs(rie.logs())
