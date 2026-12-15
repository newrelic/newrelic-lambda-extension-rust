"""Builds the RIE image once, starts a fresh container per test, and gives tests `invoke()` plus
the fake backend's view of what the extension sent."""
import base64
import gzip
import json
import re
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
IMAGE = "nr-ext-rie-test"
INVOKE_URL = "http://127.0.0.1:9000/2015-03-31/functions/function/invocations"
MOCK_URL = "http://127.0.0.1:9999"
LICENSE_KEY = "0" * 40  # a dummy; leak tests use a recognizable one
HANDSHAKE = {"preconnect", "connect"}
AGENT_IMAGE = "nr-ext-rie-agent-test"
AGENT_PAYLOAD_RECEIVED = "Received agent payload #"  # logged for every payload (the "complete" line only for the first 5)


def _post(url: str, body: object | bytes | None = None, timeout: int = 60) -> bytes:
    data = body if isinstance(body, bytes) else json.dumps(body if body is not None else {}).encode()
    return urllib.request.urlopen(urllib.request.Request(url, data=data, method="POST"), timeout=timeout).read()


def _post_invoke(errors: list[Exception]) -> None:
    """The invoke request. RIE can refuse or reset a request that arrives while it is still starting,
    so retry connection errors (never a timeout: that request was accepted and is running)."""
    for _ in range(20):
        try:
            _post(INVOKE_URL)
            return
        except (urllib.error.HTTPError, TimeoutError) as err:  # the request was accepted: do not run it again
            errors.append(err)
            return
        except (ConnectionError, urllib.error.URLError):
            time.sleep(0.5)
    errors.append(ConnectionError("RIE never accepted the invoke"))


def agent_payload(tag: str, took: float | None = None) -> bytes:
    """What a language agent writes to the pipe: ["2", base64(gzip(json))]. `tag` keeps payloads distinct;
    `took` (seconds) adds the transaction duration the high tier uses to tell a short invoke from a long one."""
    event = [None, {"reservoir_size": 1, "events_seen": 1}, [[{"type": "RieTest", "tag": tag, "timestamp": 1}, {}]]]
    data = {"custom_event_data": event}
    if took is not None:
        data["analytic_event_data"] = [None, {"reservoir_size": 1, "events_seen": 1},
                                       [[{"type": "Transaction", "duration": took, "timestamp": 1}, {}, {}]]]
    packed = base64.b64encode(gzip.compress(json.dumps(data).encode())).decode()
    return f'["2","{packed}"]'.encode()


class Rie:
    def __init__(self, name: str) -> None:
        self.name = name
        self.seen: set[str] = set()

    # --- driving the extension -------------------------------------------------------------
    def _wait_for(self, pattern: str, skip: set[str] | None = None, seconds: int = 30) -> str:
        deadline = time.time() + seconds
        while time.time() < deadline:
            for found in re.findall(pattern, self.logs()):
                if found not in (skip or set()):
                    return found
            time.sleep(0.2)
        raise TimeoutError(f"{pattern!r} not in logs:\n{self.logs()[-3000:]}")

    def invoke(self, agent: bool = True, report: bool = False, real_agent: bool = False, took: float | None = None) -> str:
        """One invoke; returns its request id. RIE has no Telemetry API (and, in the base image, no
        language agent), so play them: platform.start, the agent's payload on the pipe, then
        runtimeDone (+ report). With `real_agent` the function's own agent writes the payload; wait
        for the extension to receive it, as the real Telemetry API delivers runtimeDone after it."""
        payloads_before = self.logs().count(AGENT_PAYLOAD_RECEIVED)
        errors: list[Exception] = []
        caller = threading.Thread(target=_post_invoke, args=(errors,), daemon=True)
        caller.start()
        request_id = self._wait_for(r"Starting processing for request: ([0-9a-f-]{36})", self.seen)
        self.seen.add(request_id)
        port = self._wait_for(r"Telemetry listener started on 0\.0\.0\.0:(\d+)")
        now = datetime.now(timezone.utc).isoformat()

        def telemetry(*events: dict) -> None:
            _post(f"{MOCK_URL}/__telemetry?port={port}", list(events))

        telemetry({"time": now, "type": "platform.start", "record": {"requestId": request_id}},
                  {"time": now, "type": "function", "record": "rie-test log line"})
        if real_agent:
            deadline = time.time() + 30
            while self.logs().count(AGENT_PAYLOAD_RECEIVED) <= payloads_before and time.time() < deadline:
                time.sleep(0.2)
            assert self.logs().count(AGENT_PAYLOAD_RECEIVED) > payloads_before, "the agent wrote no payload"
        elif agent:
            _post(f"{MOCK_URL}/__agent", agent_payload(request_id, took))
        done = {"time": now, "type": "platform.runtimeDone",
                "record": {"requestId": request_id, "status": "success", "metrics": {"durationMs": 5.0, "producedBytes": 0}}}
        events = [done]
        if report:
            events.append({"time": now, "type": "platform.report", "record": {
                "requestId": request_id, "status": "success",
                "metrics": {"durationMs": 5.0, "billedDurationMs": 6, "memorySizeMB": 128, "maxMemoryUsedMB": 40}}})
        telemetry(*events)
        caller.join(60)
        assert not caller.is_alive(), "invoke did not return after runtimeDone"
        assert not errors, errors
        return request_id

    def invoke_plain(self) -> None:
        """Just call the function: no simulated Telemetry API or agent (for an extension that does nothing)."""
        _post(INVOKE_URL)

    # --- steering and observing the fake backend --------------------------------------------
    def mode(self, **statuses: int) -> None:
        _post(f"{MOCK_URL}/__mode", statuses)

    def requests(self) -> list[dict]:
        return json.loads(urllib.request.urlopen(f"{MOCK_URL}/__requests", timeout=10).read())

    def mark(self) -> int:
        return len(self.requests())

    def sent_since(self, mark: int) -> list[str]:
        """Request ids (fake-agent tags) whose data the collector accepted since `mark`, in arrival order."""
        return [t for r in self.requests()[mark:] if r["kind"] == "collector" and r["status"] == 200 for t in r["tags"]]

    def agent_posts(self) -> list[dict]:
        """Collector sends of agent data (everything but the handshake)."""
        return [r for r in self.requests() if r["kind"] == "collector" and r["method"] not in HANDSHAKE]

    def stop(self, seconds: int = 30) -> None:
        """SIGTERM the container: Lambda's shutdown path (the extension gets SHUTDOWN and flushes)."""
        subprocess.run(["docker", "stop", "-t", str(seconds), self.name], capture_output=True, check=True, timeout=seconds + 60)

    def persisted(self) -> list[dict]:
        """Everything the fake backend received, read from the stopped container's disk."""
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "requests.jsonl"
            subprocess.run(["docker", "cp", f"{self.name}:/tmp/requests.jsonl", str(target)], capture_output=True, check=True, timeout=60)
            return [json.loads(line) for line in target.read_text().splitlines() if line]

    def logs(self) -> str:
        done = subprocess.run(["docker", "logs", self.name], capture_output=True, text=True, check=True, timeout=60)
        return done.stdout + done.stderr

    def wait_for(self, predicate: Callable[[list[dict]], bool], seconds: int = 30) -> list[dict]:
        deadline = time.time() + seconds
        while time.time() < deadline:
            seen = self.requests()
            if predicate(seen):
                return seen
            time.sleep(0.5)
        return self.requests()


@pytest.fixture(scope="session")
def image() -> str:
    subprocess.run(["docker", "build", "-f", "rie-tests/Dockerfile", "-t", IMAGE, "."], cwd=ROOT, check=True, timeout=3600)
    return IMAGE


def _start(image: str, env: dict[str, str] | None = None) -> Iterator[Rie]:
    name = f"nr-rie-{uuid.uuid4().hex[:8]}"
    settings = {"NEW_RELIC_LICENSE_KEY": LICENSE_KEY, **(env or {})}
    flags = [arg for key, value in settings.items() for arg in ("-e", f"{key}={value}")]
    # Published on loopback only: nothing is reachable from outside this machine.
    subprocess.run(
        ["docker", "run", "-d", "--name", name, *flags,
         "-p", "127.0.0.1:9000:8080", "-p", "127.0.0.1:9999:9999", image],
        check=True,
        timeout=120,
    )
    box = Rie(name)
    try:
        deadline = time.time() + 30
        while True:
            try:
                box.requests()
                socket.create_connection(("127.0.0.1", 9000), timeout=1).close()  # RIE's port opens after the mock's
                break
            except OSError:
                if time.time() > deadline:
                    pytest.fail("the RIE container never became ready")
                time.sleep(0.5)
        yield box
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=120)


def _warmed(image: str, options: dict) -> Iterator[Rie]:
    """options: {"env": {...container env...}, "warmup": False to skip the handshake warm-up}."""
    for box in _start(image, options.get("env")):
        if options.get("warmup", True):
            box.invoke(agent=False)  # the extension finishes its handshake before the test starts
            box.wait_for(lambda r: HANDSHAKE <= {x["method"] for x in r})
        yield box


@pytest.fixture()
def rie(image: str, request: pytest.FixtureRequest) -> Iterator[Rie]:
    yield from _warmed(image, getattr(request, "param", {}))


@pytest.fixture(scope="session")
def agent_image(image: str) -> str:
    subprocess.run(["docker", "build", "-f", "rie-tests/Dockerfile.agent", "-t", AGENT_IMAGE, "."], cwd=ROOT, check=True, timeout=1800)
    return AGENT_IMAGE


@pytest.fixture()
def rie_agent(agent_image: str, request: pytest.FixtureRequest) -> Iterator[Rie]:
    """Real handler + real Python agent + real extension; only the Telemetry API is played by the test."""
    options = getattr(request, "param", {})
    yield from _start(agent_image, options.get("env"))


def configured(env: dict[str, str] | None = None, warmup: bool = True) -> pytest.MarkDecorator:
    """@configured({...}) runs a test in a container with extra env vars."""
    return pytest.mark.parametrize("rie", [{"env": env or {}, "warmup": warmup}], indirect=True)
