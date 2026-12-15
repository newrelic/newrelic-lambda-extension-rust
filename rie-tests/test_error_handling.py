"""Failures below the circuit breaker's threshold (N=3 here): what is buffered, what is retried."""
import re
import time

import pytest

from conftest import Rie, configured

RETRIED = r"Successfully retried [\w ]+ for request ([0-9a-f-]{36})"


def retried_ids(rie: Rie) -> list[str]:
    return re.findall(RETRIED, rie.logs())


def settle() -> None:
    time.sleep(3)  # background retries finish just after the invoke returns


def metric_statuses(rie: Rie) -> list[int]:
    return [r["status"] for r in rie.requests() if r["kind"] == "metric"]


def test_agent_payload_is_delivered(rie: Rie) -> None:
    rie.invoke()
    seen = rie.wait_for(lambda r: any(x["method"] == "custom_event_data" for x in r))
    assert [x["status"] for x in seen if x["method"] == "custom_event_data"] == [200]


def test_failed_payloads_are_retried_one_per_invoke_newest_first(rie: Rie) -> None:
    rie.mode(collector=503)
    first, second = rie.invoke(), rie.invoke()  # 2 failures: below N=3, the breaker stays closed
    settle()
    rie.mode(collector=200)
    before = len(rie.agent_posts())

    third = rie.invoke()
    settle()
    assert retried_ids(rie) == [second], f"only the newest failed invoke is retried\n{rie.logs()[-3000:]}"
    assert len(rie.agent_posts()) - before == 2, "the invoke's own payload + exactly one retry"

    rie.invoke()
    settle()
    assert retried_ids(rie) == [second, first], "the next invoke retries the next newest"
    assert third not in retried_ids(rie)


def test_transient_metric_api_error_is_buffered_and_retried(rie: Rie) -> None:
    rie.mode(metric=503)
    rie.invoke(report=True)
    settle()
    rie.mode(metric=202)
    rie.invoke(report=True)
    settle()
    assert sorted(metric_statuses(rie)) == [202, 202, 503], "503 once, then its retry + the next report"


def test_permanent_metric_api_error_is_dropped_not_retried(rie: Rie) -> None:
    rie.mode(metric=400)
    rie.invoke(report=True)
    settle()
    rie.mode(metric=202)
    rie.invoke(report=True)
    settle()
    assert metric_statuses(rie) == [400, 202], "a 400 is never sent again"


def test_a_failed_payload_is_never_retried_in_the_invoke_that_failed(rie: Rie) -> None:
    rie.mode(collector=503)
    base = len(rie.agent_posts())

    first = rie.invoke()
    settle()
    assert len(rie.agent_posts()) - base == 1, "the first invoke only sends its own payload: no retry of itself"
    assert retried_ids(rie) == []

    rie.invoke()
    settle()
    # own payload + one retry of the *earlier* failure; the second invoke's own failure waits for the third
    assert len(rie.agent_posts()) - base == 3
    assert re.search(rf"Failed to retry \w+ for request {first}", rie.logs()), "the retry of the earlier failure ran"


def test_a_full_buffer_names_the_request_it_drops(rie: Rie) -> None:
    from test_circuit_breaker import N, fail_until_open

    ids = fail_until_open(rie)
    # 3 skip windows of 2N with a failing probe between them: 6N skipped invokes, more than the 4N cap
    ids += [rie.invoke() for _ in range(2 * N + 1 + 2 * N + 1 + 2 * N)]
    settle()
    dropped = re.findall(r"dropping \d+ (?:payload\(s\)|item\(s\)) of request ([0-9a-f-]{36}) \(the oldest\)", rie.logs())
    assert dropped, f"buffer cap is 4N={4 * N} invocations; nothing was dropped\n{rie.logs()[-3000:]}"
    assert set(dropped) <= set(ids), "the log names a request this test invoked"
    assert dropped[0] == min(dropped, key=ids.index), "the oldest request goes first"


def log_posts(rie: Rie, since: int = 0) -> list[dict]:
    return [r for r in rie.requests()[since:] if r["kind"] == "log"]


@configured({"NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_THRESHOLD": "50"})
def test_a_failed_log_send_is_not_retried_in_the_invoke_that_failed(rie: Rie) -> None:
    rie.mode(log=503)
    mark = rie.mark()
    rie.invoke()
    settle()
    assert len(log_posts(rie, mark)) == 1, f"one attempt, the retry waits for the next invoke: {log_posts(rie, mark)}"


@pytest.mark.xfail(reason="finding: the whole failed-log backlog is resent in the first invoke after recovery "
                          "(one merged POST); it should be spread over invokes", strict=False)
@configured({"NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_THRESHOLD": "50"})
def test_failed_logs_are_retried_spread_over_invokes_not_all_at_once(rie: Rie) -> None:
    rie.mode(log=503)
    for _ in range(3):  # each invoke carries one function log line
        rie.invoke()
    settle()
    rie.mode(log=202)
    rie.invoke()
    settle()
    sent = [int(n) for n in re.findall(r"Invocation retry: sent (\d+) logs successfully", rie.logs())]
    assert sum(sent) <= 1, f"the first invoke after recovery resent {sum(sent)} earlier logs; expected at most 1"
