"""One extension life, init to shutdown: register, subscribe, handshake, invokes, SHUTDOWN, flush."""
import pytest

from conftest import Rie
from test_error_handling import settle

IN_ORDER = [
    "registering extension",
    "subscribed to Telemetry API",
    "Extension initialization successful",
    "eventType=INVOKE",
    "eventType=SHUTDOWN",
    "APM mode shutdown: All data processed",
    "New Relic Extension shutting down after",
]


def assert_ordered(logs: str) -> None:
    positions = [logs.index(step) for step in IN_ORDER]
    assert positions == sorted(positions), dict(zip(IN_ORDER, positions))
    # the handshake runs alongside the first invoke (not before it), but always before shutdown
    assert logs.index("PreConnect successful") < logs.index("Connect successful") < logs.index("eventType=SHUTDOWN")


def test_default_tier_init_to_shutdown_flushes_what_is_buffered(rie: Rie) -> None:
    rie.mode(collector=503)
    first, second = rie.invoke(), rie.invoke()  # both fail: below N, so buffered and retried
    settle()
    rie.mode(collector=200)
    before = rie.mark()

    rie.stop()

    logs = rie.logs()
    assert_ordered(logs)
    flushed = [r for r in rie.persisted()[before:] if r["status"] == 200]
    assert {first, second} <= {t for r in flushed for t in r["tags"]}, "buffered payloads go out at shutdown"
    assert any(r["method"] == "error_event_data" for r in flushed), "the shutdown error event is sent"
    assert "[NR_EXT] ERROR" not in logs, logs[-3000:]


@pytest.mark.xfail(reason="finding: after the flush the process does not exit; RIE kills it at the 2s deadline "
                          "(probably a blocking pipe read keeping the Tokio runtime alive)", strict=False)
def test_extension_exits_within_the_shutdown_deadline(rie: Rie) -> None:
    rie.invoke()
    rie.stop()
    assert "did not exit after deadline" not in rie.logs()


def test_real_agent_init_to_shutdown(rie_agent: Rie) -> None:
    rie_agent.invoke(real_agent=True, report=True)
    rie_agent.invoke(real_agent=True, report=True)
    rie_agent.stop()

    logs = rie_agent.logs()
    assert_ordered(logs)
    seen = rie_agent.persisted()
    assert {r["kind"] for r in seen} >= {"handshake", "collector", "metric", "log"}
    assert all(r["status"] < 300 for r in seen), seen
    assert "[NR_EXT] ERROR" not in logs, logs[-3000:]
