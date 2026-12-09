"""Circuit breaker, default tier, N=3: opens after 3 failures, skips 2N=6 invokes, then one probe."""
import re
import time

from conftest import Rie
from test_error_handling import retried_ids, settle

N = 3


def fail_until_open(rie: Rie) -> list[str]:
    rie.mode(collector=503)
    ids = [rie.invoke() for _ in range(N)]
    settle()
    assert re.search(rf"opened after {N} consecutive failures", rie.logs()), rie.logs()[-3000:]
    return ids


def test_open_breaker_skips_sends_for_2n_invokes(rie: Rie) -> None:
    fail_until_open(rie)
    posts = len(rie.agent_posts())
    for _ in range(2 * N):
        rie.invoke()
    settle()
    assert len(rie.agent_posts()) == posts, "nothing is sent while the breaker is open"


def test_probe_closes_the_breaker_then_each_buffer_retries_its_newest_once(rie: Rie) -> None:
    failed = fail_until_open(rie)
    skipped = [rie.invoke() for _ in range(2 * N)]  # buffered while open
    settle()
    already = retried_ids(rie)
    rie.mode(collector=200)
    before = len(rie.agent_posts())

    probe = rie.invoke()  # the 2N+1th invoke after opening: one live send, no buffer retry
    settle()
    assert len(rie.agent_posts()) - before == 1, "the probe is the invoke's own payload only"
    assert "closed: retry succeeded" in rie.logs()
    assert retried_ids(rie) == already, "no buffered payload rides the probe"

    after = len(rie.agent_posts())
    rie.invoke()
    settle()
    # One retry per buffer, each its own newest: the skipped invokes sit in the agent-payload buffer,
    # the original failed sends in the per-type telemetry buffer (they are not the same invocation).
    assert set(retried_ids(rie)[len(already):]) == {skipped[-1], failed[-1]}, (
        f"failed={failed}\nskipped={skipped}\nprobe={probe}")
    assert len(rie.agent_posts()) - after == 3, "own payload + one retry from each of the two buffers"
    assert probe not in retried_ids(rie)


def test_failed_probe_reopens_the_breaker(rie: Rie) -> None:
    fail_until_open(rie)
    for _ in range(2 * N):
        rie.invoke()
    rie.invoke()  # the probe, still failing
    settle()
    assert "reopened: retry failed" in rie.logs()
    posts = len(rie.agent_posts())
    rie.invoke()
    settle()
    assert len(rie.agent_posts()) == posts, "open again: the next invoke sends nothing"
