"""Environment variables that steer the send path: what they change, and what a bad value does."""
import re
import time

import pytest

from conftest import Rie, configured
from test_error_handling import settle
from test_tiers import HIGH

THRESHOLD = "NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_THRESHOLD"
SKIP = "NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_SKIP_INVOKES"
TIER = "NEW_RELIC_EXTENSION_MODE"


def failures_to_open(rie: Rie, limit: int) -> int:
    """Fail every send; how many consecutive failures did the breaker take to open?"""
    rie.mode(collector=503)
    for _ in range(limit):
        rie.invoke()
        found = re.search(r"opened after (\d+) consecutive failures", rie.logs())
        if found:
            return int(found.group(1))
    raise AssertionError(f"the breaker never opened in {limit} invokes")


@pytest.mark.parametrize("rie,expected", [
    ({"env": {THRESHOLD: "2"}}, 2),
    ({"env": {THRESHOLD: "0"}}, 1),            # clamped: 0 would open at once and never recover
    ({"env": {THRESHOLD: ""}}, 10),            # empty = unset = the default tier's 10
    ({"env": {THRESHOLD: "abc"}}, 10),         # invalid: warns, then the default tier's 10
    ({"env": {THRESHOLD: "-4"}}, 10),
], indirect=["rie"])
def test_breaker_threshold_value(rie: Rie, expected: int) -> None:
    assert failures_to_open(rie, limit=13) == expected


@pytest.mark.parametrize("rie,expected", [
    ({"env": {SKIP: "2"}}, 2),
    ({"env": {SKIP: "0"}}, 1),                 # raised to 1
    ({"env": {SKIP: ""}}, 30),                 # empty = unset = the default tier's 30
    ({"env": {SKIP: "abc"}}, 30),              # invalid: warns, then the default tier's 30
], indirect=["rie"])
def test_breaker_skip_window_value(rie: Rie, expected: int) -> None:
    failures_to_open(rie, limit=13)
    for _ in range(expected + 3):
        rie.invoke()
        found = re.search(r"half-open: (\d+) invocations skipped", rie.logs())
        if found:
            assert int(found.group(1)) == expected
            return
    raise AssertionError(f"the breaker never probed after {expected + 3} more invokes")


@configured({THRESHOLD: "abc"})
def test_invalid_threshold_is_warned_about_and_falls_back(rie: Rie) -> None:
    assert f"Invalid {THRESHOLD} value 'abc' - falling back to 10" in rie.logs()


@configured({**HIGH, THRESHOLD: ""})
def test_high_tier_default_threshold_is_5(rie: Rie) -> None:
    assert failures_to_open(rie, limit=10) == 5


@configured({TIER: "ultra"})
def test_unknown_tier_warns_and_behaves_as_default(rie: Rie) -> None:
    assert f"Unknown {TIER} value 'ultra' - falling back to 'default'" in rie.logs()
    mark = rie.mark()
    rid = rie.invoke()
    time.sleep(2)
    assert rie.sent_since(mark) == [rid], "default tier sends the invoke's own data in that invoke"


@configured({**HIGH, TIER: "  High "})
def test_tier_value_is_trimmed_and_case_insensitive(rie: Rie) -> None:
    mark = rie.mark()
    first = rie.invoke()
    assert rie.sent_since(mark) == [], "high tier: an invoke's data waits for the next invoke"
    rie.invoke()
    time.sleep(2)
    assert first in rie.sent_since(mark)


@configured({TIER: "high"})
def test_high_tier_sends_every_invoke_by_default_even_short_ones(rie: Rie) -> None:
    mark = rie.mark()
    first = rie.invoke(took=0.005)  # the agent says 5 ms: it would be "short" if the threshold were on
    rie.invoke(took=0.005)
    time.sleep(2)
    assert first in rie.sent_since(mark), "the short-invoke drop is opt-in: by default every invoke is sent"


# Opting in: the extension waits threshold + 25 ms for the agent's payload before it calls an invoke long. The
# test driver needs a few hundred ms to deliver one, so use the largest threshold (1 s).
@configured({TIER: "high", "NEW_RELIC_EXTENSION_APM_SHORT_INVOKE_THRESHOLD_MS": "1000"})
def test_opting_in_with_a_duration_drops_short_invokes_and_keeps_long_ones(rie: Rie) -> None:
    mark = rie.mark()
    for _ in range(3):
        rie.invoke(took=0.005)  # the agent says the transaction took 5 ms: short, nothing is sent
    settle()
    assert rie.sent_since(mark) == [], "short invokes without an error send nothing"

    long_one = rie.invoke(took=1.5)
    rie.invoke(took=0.005)
    time.sleep(2)
    assert long_one not in rie.sent_since(mark), "a short invoke sends nothing, not even earlier invokes' data"
    rie.invoke(took=1.5)
    time.sleep(2)
    assert long_one in rie.sent_since(mark), "the next long invoke sends what earlier invokes left"


@configured({"NEW_RELIC_APM_LAMBDA_MODE": "false"}, warmup=False)
def test_serverless_mode_ships_everything_to_the_log_endpoint_with_no_handshake(rie: Rie) -> None:
    rie.invoke()
    seen = rie.wait_for(lambda r: any(x["kind"] == "log" for x in r))
    assert {x["kind"] for x in seen} == {"log"}, f"agent payload and logs both go to /log, nothing else: {seen}"


@configured({"NEW_RELIC_APM_LAMBDA_MODE": "false"}, warmup=False)
def test_serverless_mode_survives_a_failing_endpoint_and_recovers(rie: Rie) -> None:
    rie.mode(log=503)
    rie.invoke()
    rie.invoke()
    settle()
    rie.mode(log=202)
    rie.invoke()
    seen = rie.wait_for(lambda r: any(x["kind"] == "log" and x["status"] == 202 for x in r))
    assert any(x["kind"] == "log" and x["status"] == 202 for x in seen)
    assert "panicked" not in rie.logs()


@configured({"NEW_RELIC_EXTENSION_SEND_FUNCTION_LOGS": "false"})
def test_function_logs_can_be_switched_off(rie: Rie) -> None:
    rie.invoke()
    rie.invoke()
    settle()
    assert [r for r in rie.requests() if r["kind"] == "log"] == []


@configured({"NEW_RELIC_APM_DISABLE_TELEMETRY": "custom_event_data"})
def test_a_disabled_telemetry_type_is_neither_sent_nor_buffered(rie: Rie) -> None:
    mark = rie.mark()
    rie.invoke()
    settle()
    assert "Received agent payload #" in rie.logs(), "the payload did arrive: the type is dropped on purpose, not missing"
    assert rie.sent_since(mark) == []
    rie.stop()  # nor does the shutdown flush resurrect it
    assert all(not r["tags"] for r in rie.persisted()[mark:] if r["kind"] == "collector")


@configured({"NEW_RELIC_LAMBDA_EXTENSION_ENABLED": "false"}, warmup=False)
def test_a_disabled_extension_sends_nothing(rie: Rie) -> None:
    rie.invoke_plain()
    settle()
    assert rie.requests() == []
    assert "no-op mode" in rie.logs()
