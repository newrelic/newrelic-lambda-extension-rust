"""No secret reaches the logs. A recognizable license key, TRACE logging and every way a backend can
misbehave (the leak matrix): the key and any URL query that carries it must never be printed.
(Proxy credentials are not covered here: loopback traffic bypasses a proxy, so RIE cannot exercise one.)"""
import pytest

from conftest import Rie

SENTINEL = "a1b2c3d4e5f60718293a4b5c6d7e8f90SENTNRAL"  # 40 chars, easy to grep
BASE = {
    "NEW_RELIC_LICENSE_KEY": SENTINEL,
    "NEW_RELIC_EXTENSION_LOG_LEVEL": "trace",
    "NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_THRESHOLD": "1000",  # keep sending: the breaker would hide the failures
    "NEW_RELIC_APM_HANDSHAKE_TIMEOUT_SECS": "1",
}
ERRORS = [500, 401, 429, "reset", "nonjson", "wrongshape", "echo", "redirect"]
MATRIX = {
    # name: (container options, which fake endpoint to break, modes to cycle through, extra invoke arguments)
    "collector": ({"env": BASE}, "collector", [500, 401, "reset", "nonjson", "echo", "redirect"], {}),
    "metric": ({"env": BASE}, "metric", [500, 429, "reset", "nonjson", "echo", "redirect"], {"report": True}),
    "log": ({"env": BASE}, "log", [500, "reset", "echo", "redirect"], {}),
    # serverless mode has no collector: the agent payload and the logs both go to the log endpoint
    "serverless": ({"env": {**BASE, "NEW_RELIC_APM_LAMBDA_MODE": "false"}, "warmup": False}, "log", [500, "reset", "echo"], {}),
}
# One fresh container per handshake mode: after a permanent failure (a 401, say) the extension stops
# retrying the handshake, so later modes in the same container would never be exercised.
for _mode in ERRORS + ["hang"]:
    MATRIX[f"handshake-{_mode}"] = ({"env": BASE, "warmup": False}, "handshake", [_mode], {})


def leaking_lines(logs: str) -> list[str]:
    """Distinct log lines (shortened) that show the key or a key-bearing URL query."""
    seen: list[str] = []
    for line in logs.splitlines():
        if any(secret in line for secret in (SENTINEL, "license_key=")):
            short = line[:200]
            if short not in seen:
                seen.append(short)
    return seen


def assert_no_secret_in_logs(logs: str) -> None:
    leaks = leaking_lines(logs)
    assert not leaks, f"{len(leaks)} log line(s) leak a secret:\n" + "\n".join(leaks[:6])


@pytest.mark.parametrize("rie,name", [(opts, name) for name, (opts, _, _, _) in MATRIX.items()],
                         indirect=["rie"], ids=list(MATRIX))
def test_no_secret_is_logged_when_the_backend_misbehaves(rie: Rie, name: str) -> None:
    _, kind, modes, invoke_args = MATRIX[name]
    for mode in modes:
        rie.mode(**{kind: mode})
        rie.invoke(**invoke_args)
        rie.invoke(**invoke_args)
    rie.mode(**{kind: 200 if kind in ("handshake", "collector") else 202})
    rie.invoke(**invoke_args)
    rie.stop()  # the shutdown path logs too

    seen = rie.persisted()
    assert any(r["key"] for r in seen), "the extension did use the key: this is not a vacuous pass"
    reached = {r["status"] for r in seen if r["kind"] == kind}
    never = [m for m in modes if m not in reached]
    assert not never, f"these failure modes never reached the {kind} endpoint, so they proved nothing: {never}"
    assert_no_secret_in_logs(rie.logs())
