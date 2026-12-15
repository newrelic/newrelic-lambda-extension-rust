"""Init to end with nothing faked but the Telemetry API (RIE has none): the real handler, wrapped by the
real New Relic Python agent, and the real extension."""
from conftest import HANDSHAKE, Rie


def test_function_agent_and_extension_run_end_to_end(rie_agent: Rie) -> None:
    rie_agent.invoke(real_agent=True, report=True)
    seen = rie_agent.wait_for(lambda r: {x["kind"] for x in r} >= {"collector", "metric", "log"})

    sent = {x["method"] for x in seen if x["kind"] == "collector"} - HANDSHAKE
    assert sent, f"the agent's data never reached the collector\n{rie_agent.logs()[-3000:]}"
    assert all(x["status"] < 300 for x in seen), seen
    assert {x["kind"] for x in seen} >= {"metric", "log"}, "platform metrics and function logs were sent"

    logs = rie_agent.logs()
    assert logs.index("Extension initialization successful") < logs.index("PreConnect successful")
    assert "[NR_EXT] ERROR" not in logs, logs[-3000:]


def _opened(rie: Rie) -> int:
    return rie.logs().count("consecutive failures")


def test_all_successes_never_open_the_breaker(rie_agent: Rie) -> None:
    for _ in range(4):
        rie_agent.invoke(real_agent=True, report=True)
    seen = rie_agent.wait_for(lambda r: {"handshake", "collector", "metric", "log"} <= {x["kind"] for x in r})
    assert {"handshake", "collector", "metric", "log"} <= {x["kind"] for x in seen}, seen
    assert all(x["status"] < 300 for x in seen), seen
    assert _opened(rie_agent) == 0


def test_failures_below_the_threshold_then_success_never_open_the_breaker(rie_agent: Rie) -> None:
    rie_agent.mode(collector=503)
    rie_agent.invoke(real_agent=True)
    rie_agent.invoke(real_agent=True)  # 2 failures: N is 3
    rie_agent.mode(collector=200)
    rie_agent.invoke(real_agent=True)  # success resets the count
    rie_agent.mode(collector=503)
    rie_agent.invoke(real_agent=True)
    rie_agent.invoke(real_agent=True)  # 2 more failures: still not 3 in a row
    rie_agent.mode(collector=200)
    rie_agent.invoke(real_agent=True)
    assert _opened(rie_agent) == 0, "never 3 failures in a row, so the breaker never opens"


def test_open_probe_success_closes_and_it_then_stays_closed(rie_agent: Rie) -> None:
    rie_agent.mode(collector=503)
    for _ in range(3):
        rie_agent.invoke(real_agent=True)
    assert _opened(rie_agent) == 1, "opened after 3 failures in a row"
    for _ in range(6):
        rie_agent.invoke(real_agent=True)  # skipped while open
    rie_agent.mode(collector=200)
    rie_agent.invoke(real_agent=True)  # the probe
    assert "closed: retry succeeded" in rie_agent.logs()
    for _ in range(3):
        rie_agent.invoke(real_agent=True)
    assert _opened(rie_agent) == 1, "it stays closed: no second opening"
