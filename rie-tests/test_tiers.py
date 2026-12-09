"""Circuit breaker N=3 (open window 2N=6), once per tier: which invocation's data the collector accepts
at every step. Default tier sends the invoke's own data; high tier sends the previous invoke's."""
import time

from conftest import Rie, configured

N = 3
HIGH = {"NEW_RELIC_EXTENSION_SEND_TIER": "high"}  # the short-invoke threshold stays at its default (off)


def step(rie: Rie, ids: list[str]) -> list[str]:
    """One invoke; returns the request ids whose data the collector accepted during it."""
    mark = rie.mark()
    ids.append(rie.invoke())
    time.sleep(2.5)  # background retries finish just after the invoke returns
    return rie.sent_since(mark)


def fail_until_open(rie: Rie, ids: list[str]) -> None:
    rie.mode(collector=503)
    while "opened after" not in rie.logs():
        assert len(ids) < 10, "the breaker never opened"
        assert step(rie, ids) == []


def skip_window(rie: Rie, ids: list[str]) -> list[str]:
    skipped = []
    for _ in range(2 * N):
        assert step(rie, ids) == [], "nothing is accepted while the breaker is open"
        skipped.append(ids[-1])
    return skipped


def test_default_tier_probe_is_its_own_data_then_each_buffer_drains_newest_first(rie: Rie) -> None:
    ids: list[str] = []
    fail_until_open(rie, ids)
    failed = list(ids)
    skipped = skip_window(rie, ids)
    rie.mode(collector=200)

    assert step(rie, ids) == [ids[-1]], "the probe is the invoke's own data and nothing buffered"

    retried_failed: list[str] = []
    for k in range(1, 4):
        sent = step(rie, ids)
        assert len(sent) == 3, f"own + newest skipped + one original failure: {sent}"
        assert {ids[-1], skipped[-k]} <= set(sent)
        (original,) = set(sent) - {ids[-1], skipped[-k]}
        assert original in failed
        retried_failed.append(original)
    assert set(retried_failed) == set(failed), "each original failure is retried once, none twice"
    assert rie.logs().count("closed: retry succeeded") == 1


@configured(HIGH)
def test_high_tier_probe_carries_the_previous_invokes_data(rie: Rie) -> None:
    ids: list[str] = []
    fail_until_open(rie, ids)
    failed = ids[:-1]  # the last of them was buffered by the open breaker, not sent and failed
    skipped = skip_window(rie, ids)
    rie.mode(collector=200)

    assert step(rie, ids) == [skipped[-1]], "the probe sends the previous invoke's data"

    retried_failed: list[str] = []
    for k in range(1, 4):
        sent = step(rie, ids)
        previous = ids[-2]
        assert len(sent) == 3, f"previous invoke + newest buffered + one original failure: {sent}"
        assert {previous, skipped[-1 - k]} <= set(sent)
        (original,) = set(sent) - {previous, skipped[-1 - k]}
        assert original in failed
        retried_failed.append(original)
    assert set(retried_failed) == set(failed)
    assert rie.logs().count("closed: retry succeeded") == 1
