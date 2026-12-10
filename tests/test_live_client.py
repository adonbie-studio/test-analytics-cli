"""Client live commun, avec une plateforme simulée (httpx.MockTransport)."""

import gzip
import json

import httpx
import pytest

from test_analytics_cli.live import client as live
from test_analytics_cli.live.pytest_plugin import _status, identity

SECRET = "ta_AbCdEfGh_" + "s" * 43


def platform(handler=None):
    calls = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if handler is not None:
            response = handler(request, len(calls))
            if response is not None:
                return response
        if request.url.path.endswith("/live-sessions"):
            return httpx.Response(201, json={"id": "s-1", "max_batch_events": 500})
        return httpx.Response(202, json={"accepted": 1, "duplicates": 0, "rejected": []})

    return calls, httpx.MockTransport(respond)


def _client(transport, tmp_path, **options):
    return live.LiveClient(
        "https://ta.example",
        SECRET,
        "run-1",
        project_id="p-1",
        transport=transport,
        session_file=str(tmp_path / "live.json"),
        sleep=lambda _s: None,
        flush_interval=0.01,
        **options,
    )


def _events(calls):
    return [
        event
        for request in calls
        if request.url.path.endswith("/events")
        for event in json.loads(gzip.decompress(request.content))["events"]
    ]


def test_events_are_sent_in_gzip_batches_and_the_session_is_written(tmp_path):
    calls, transport = platform()
    client = _client(transport, tmp_path)

    assert client.start() is True
    client.test_started("t1", suite_path=["s"])
    client.test_finished("t1", "PASSED", suite_path=["s"], duration_ms=12)
    client.test_finished("t2", "WEIRD", suite_path=["s"])
    client.finish(expected_total=2)

    events = _events(calls)
    assert [e["type"] for e in events] == [
        "TEST_STARTED", "TEST_FINISHED", "TEST_FINISHED", "RUN_FINISHED",
    ]  # fmt: skip
    assert events[2]["test"]["status"] == "BROKEN"  # statut inconnu normalisé
    assert events[-1]["expected_total"] == 2
    assert len({e["event_id"] for e in events}) == 4
    assert all(e["test"]["worker_id"] for e in events if "test" in e)
    sent = next(r for r in calls if r.url.path.endswith("/events"))
    assert sent.headers["content-encoding"] == "gzip"
    assert json.loads((tmp_path / "live.json").read_text())["live_session_id"] == "s-1"


def test_a_retry_after_and_transient_errors_are_retried(tmp_path):
    def flaky(request, n):
        if request.url.path.endswith("/events") and n == 2:
            return httpx.Response(429, headers={"Retry-After": "1"})
        if request.url.path.endswith("/events") and n == 3:
            return httpx.Response(503)
        return None

    calls, transport = platform(flaky)
    client = _client(transport, tmp_path)
    client.start()
    client.test_finished("t1", "PASSED")
    client.finish()

    assert [e["test"]["name"] for e in _events(calls) if "test" in e].count("t1") >= 1
    assert client.enabled is True


def test_a_refused_session_disables_the_client_silently(tmp_path, caplog):
    calls, transport = platform(
        lambda request, n: (
            httpx.Response(403, json={"code": "live_disabled"})
            if request.url.path.endswith("/live-sessions")
            else None
        )
    )
    client = _client(transport, tmp_path)

    assert client.start() is False
    client.test_finished("t1", "PASSED")
    client.finish()

    assert client.enabled is False
    assert not any(r.url.path.endswith("/events") for r in calls)
    assert "live_disabled" in caplog.text and SECRET not in caplog.text


def test_an_unreachable_platform_never_raises(tmp_path):
    def down(request, n):
        if request.url.path.endswith("/events"):
            raise httpx.ConnectError("refused")
        return None

    _, transport = platform(down)
    client = _client(transport, tmp_path, max_failures=2, finish_timeout=0.5)
    client.start()
    for i in range(5):
        client.test_finished(f"t{i}", "PASSED")
    client.finish()

    assert client.enabled is False


def test_the_buffer_is_bounded(tmp_path):
    client = _client(platform()[1], tmp_path, max_buffer=3, batch_size=1000)
    client.session_id = "s-1"
    for i in range(5):
        client.test_finished(f"t{i}", "PASSED")

    assert client._pending() == 3 and client.dropped == 2


def test_from_env_needs_the_switch_and_a_run_id(monkeypatch):
    monkeypatch.setenv("TEST_ANALYTICS_URL", "https://ta.example")
    monkeypatch.setenv("TEST_ANALYTICS_API_KEY", SECRET)
    monkeypatch.delenv("TEST_ANALYTICS_LIVE", raising=False)
    assert live.from_env("PYTEST") is None
    monkeypatch.setenv("TEST_ANALYTICS_LIVE", "1")
    monkeypatch.setenv("GITHUB_RUN_ID", "42")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    for name in ("TEST_ANALYTICS_RUN_ID", "CI_PIPELINE_ID", "BUILD_TAG", "BUILD_BUILDID"):
        monkeypatch.delenv(name, raising=False)

    client = live.from_env("PYTEST")

    assert client is not None and client.external_run_id == "42-2"
    client.finish()


CI_VARIABLES = (
    "TEST_ANALYTICS_RUN_ID", "CI_PIPELINE_ID", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT",
    "BUILD_TAG", "BUILD_BUILDID", "TEST_ANALYTICS_LIVE_RESUME",
)  # fmt: skip


@pytest.fixture
def local_env(monkeypatch, tmp_path):
    """Poste local : aucune variable de CI, live demandé, fichier de session temporaire."""
    for name in CI_VARIABLES:
        # setenv puis delenv : monkeypatch retient l'état d'origine et le rétablit, même
        # quand from_env pose TEST_ANALYTICS_RUN_ID.
        monkeypatch.setenv(name, "x")
        monkeypatch.delenv(name)
    monkeypatch.setenv("TEST_ANALYTICS_LIVE", "1")
    monkeypatch.setenv("TEST_ANALYTICS_URL", "https://ta.example")
    monkeypatch.setenv("TEST_ANALYTICS_API_KEY", SECRET)
    session_file = tmp_path / "live.json"
    monkeypatch.setenv("TEST_ANALYTICS_LIVE_SESSION_FILE", str(session_file))
    return session_file


def test_a_local_run_without_ci_gets_its_own_shared_identifier(local_env):
    import os

    client = live.from_env("PYTEST")

    assert client is not None and client.external_run_id.startswith("local-")
    # Posé dans l'environnement : les processus lancés par cette exécution le reprennent.
    assert os.environ["TEST_ANALYTICS_RUN_ID"] == client.external_run_id
    worker = live.from_env("PYTEST")
    assert worker.external_run_id == client.external_run_id
    client.finish()
    worker.finish()


def test_two_independent_local_runs_are_never_merged(local_env, monkeypatch):
    first = live.local_run_id()
    monkeypatch.delenv("TEST_ANALYTICS_RUN_ID", raising=False)
    second = live.from_env("PYTEST")

    assert first != second.external_run_id
    second.finish()


def test_an_explicit_resume_finds_the_previous_session(local_env, monkeypatch):
    local_env.write_text('{"live_session_id": "s-1", "external_run_id": "local-poste-1"}')
    monkeypatch.setenv("TEST_ANALYTICS_LIVE_RESUME", "1")

    client = live.from_env("PYTEST")

    assert client.external_run_id == "local-poste-1"
    client.finish()


def test_pytest_identity_matches_the_junit_report():
    test, name = identity("tests/api/test_login.py::TestSession::test_refresh[chrome]", "pytest")

    assert name == "test_refresh[chrome]"
    assert test["classname"] == "tests.api.test_login.TestSession"
    assert test["suite_path"] == ["pytest"]


class _Report:
    def __init__(self, when, outcome):
        self.when, self.outcome = when, outcome
        self.failed, self.skipped = outcome == "failed", outcome == "skipped"


@pytest.mark.parametrize(
    ("when", "outcome", "expected"),
    [
        ("setup", "passed", None),
        ("setup", "failed", "ERROR"),
        ("setup", "skipped", "SKIPPED"),
        ("call", "passed", "PASSED"),
        ("call", "failed", "FAILED"),
        ("call", "rerun", "FAILED"),
        ("teardown", "passed", None),
        ("teardown", "failed", "ERROR"),
    ],
)
def test_pytest_statuses_follow_the_junit_report(when, outcome, expected):
    assert _status(_Report(when, outcome)) == expected
