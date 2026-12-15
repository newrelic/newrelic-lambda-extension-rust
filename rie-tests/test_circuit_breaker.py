"""Circuit breaker, default tier, N=3: opens after 3 failures, skips 2N=6 invokes, then one probe."""
import re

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


def metric_posts(rie: Rie) -> list[dict]:
    return [r for r in rie.requests() if r["kind"] == "metric"]


def test_metric_api_breaker_opens_after_n_reports_and_skips_exactly_2n_invokes(rie: Rie) -> None:
    """One failed platform.report is one failure and one skipped invoke is one skip, not two."""
    rie.mode(metric=503)
    for _ in range(N):
        rie.invoke(report=True)
    settle()
    assert re.search(rf"MetricApi opened after {N} consecutive failures", rie.logs()), rie.logs()[-3000:]
    opened_at = len(metric_posts(rie))  # N report sends plus the one-per-invoke buffer retries

    for _ in range(2 * N - 1):
        rie.invoke(report=True)
    settle()
    assert len(metric_posts(rie)) == opened_at, "nothing is sent for the first 2N-1 invokes while open"

    rie.mode(metric=202)
    rie.invoke(report=True)  # the 2N-th invoke is still skipped: skips are counted per invoke
    settle()
    assert "MetricApi closed" not in rie.logs(), "the probe must wait for the 2N+1th invoke"
    rie.invoke(report=True)
    settle()
    assert "MetricApi closed: retry succeeded" in rie.logs(), rie.logs()[-3000:]


def test_metric_api_probe_that_fails_reopens_for_another_full_2n_wait(rie: Rie) -> None:
    rie.mode(metric=503)
    for _ in range(N + 2 * N):
        rie.invoke(report=True)
    rie.invoke(report=True)  # the probe, still failing
    settle()
    assert "MetricApi reopened: retry failed" in rie.logs(), rie.logs()[-3000:]
    posts = len(metric_posts(rie))
    for _ in range(2 * N):
        rie.invoke(report=True)
    settle()
    assert len(metric_posts(rie)) == posts, "a failed probe restarts the whole 2N wait"
