"""Commande upload, avec une plateforme simulée (httpx.MockTransport)."""

import json

import httpx
import pytest
from typer.testing import CliRunner

from test_analytics_cli import main

SECRET = "ta_AbCdEfGh_" + "s" * 43
ENV = {"TEST_ANALYTICS_URL": "https://ta.example", "TEST_ANALYTICS_API_KEY": SECRET}


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(main.time, "sleep", lambda _s: None)


@pytest.fixture
def report(tmp_path):
    path = tmp_path / "junit.xml"
    path.write_bytes(b"<testsuite><testcase name='t'/></testsuite>")
    return path


def platform(monkeypatch, handler):
    calls = []

    def record(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return handler(request, len(calls))

    monkeypatch.setattr(main, "TRANSPORT", httpx.MockTransport(record))
    return calls


def accepted(status=202):
    return httpx.Response(
        status,
        json={"ingestion_id": "i-1", "status": "PENDING", "status_url": "/api/v1/ingestions/i-1"},
    )


def run(*args, env=ENV):
    return CliRunner().invoke(main.app, ["upload", *args], env=env)


def test_upload_sends_the_report_and_its_metadata(monkeypatch, report):
    calls = platform(monkeypatch, lambda request, n: accepted())

    result = run(
        *("--format", "junit-xml", "--file", str(report), "--branch", "main"),
        *("--commit", "a3f9c1e", "--build-id", "1842", "--environment", "staging"),
        *("--browser", "firefox", "--os", "linux", "--app-version", "2.4.0"),
    )

    assert result.exit_code == 0, result.output
    assert "ingestion i-1" in result.output
    request = calls[0]
    assert request.url == "https://ta.example/api/v1/ingestions"
    assert request.headers["authorization"] == f"Bearer {SECRET}"
    body = request.content.decode()
    expected = {"format": "junit-xml", "branch": "main", "commit_sha": "a3f9c1e"}
    expected |= {"build_id": "1842", "environment": "staging", "source": "CLI"}
    expected |= {"browser": "firefox", "os": "linux", "app_version": "2.4.0"}
    for field, value in expected.items():
        assert f'name="{field}"\r\n\r\n{value}' in body
    assert "<testsuite>" in body


def test_options_override_the_environment(monkeypatch, report):
    calls = platform(monkeypatch, lambda request, n: accepted())

    run("--format", "junit-xml", "--file", str(report), "--url", "https://other.example")

    assert calls[0].url.host == "other.example"


def test_wait_follows_the_ingestion_until_completed(monkeypatch, report):
    statuses = iter(["PENDING", "PROCESSING", "COMPLETED"])

    def handler(request, n):
        if request.method == "POST":
            return accepted()
        return httpx.Response(
            200, json={"id": "i-1", "status": next(statuses), "test_run_id": "r-1"}
        )

    platform(monkeypatch, handler)

    result = run("--format", "junit-xml", "--file", str(report), "--wait", "--json")

    payload = json.loads(result.output.strip().splitlines()[-1])
    assert result.exit_code == 0
    assert (payload["status"], payload["test_run_id"], payload["exit_code"]) == (
        "COMPLETED",
        "r-1",
        0,
    )


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (lambda r, n: httpx.Response(401, json={"code": "invalid_api_key"}), 3),
        (lambda r, n: httpx.Response(403, json={"code": "insufficient_scope"}), 3),
        (lambda r, n: httpx.Response(422, json={"code": "invalid_xml", "ingestion_id": "i-9"}), 4),
        (lambda r, n: httpx.Response(413, json={"code": "payload_too_large"}), 4),
        (lambda r, n: httpx.Response(403, json={"code": "plan_limit_reached"}), 4),
        (lambda r, n: httpx.Response(403, json={"code": "subscription_expired"}), 3),
        (lambda r, n: httpx.Response(422, json={"code": "validation_error"}), 2),
        (lambda r, n: httpx.Response(503), 6),
    ],
    ids=[
        "401",
        "403",
        "rejected",
        "too-large",
        "plan-limit",
        "subscription-expired",
        "invalid-params",
        "unreachable",
    ],
)
def test_exit_codes_with_strict(monkeypatch, report, handler, expected):
    platform(monkeypatch, handler)

    result = run("--format", "junit-xml", "--file", str(report), "--strict")

    assert result.exit_code == expected, result.output


def test_failures_are_tolerated_without_strict(monkeypatch, report):
    platform(monkeypatch, lambda r, n: httpx.Response(401, json={"code": "invalid_api_key"}))

    result = run("--format", "junit-xml", "--file", str(report), "--json")

    assert result.exit_code == 0
    payload = json.loads(result.stdout.strip().splitlines()[-1])
    assert (payload["exit_code"], payload["tolerated_exit_code"]) == (0, 3)
    assert "toléré sans --strict" in result.stderr


def test_wait_reports_rejected_failed_and_timeout(monkeypatch, report):
    for final, expected in [("REJECTED", 4), ("FAILED", 5)]:
        body = {"id": "i-1", "status": final, "error": {"code": "invalid_xml"}}
        platform(
            monkeypatch,
            lambda r, n, body=body: (
                accepted() if r.method == "POST" else httpx.Response(200, json=body)
            ),
        )
        assert (
            run("--format", "junit-xml", "--file", str(report), "--wait", "--strict").exit_code
            == expected
        )

    platform(monkeypatch, lambda r, n: accepted() if r.method == "POST"
             else httpx.Response(200, json={"id": "i-1", "status": "PENDING"}))  # fmt: skip
    timed_out = run(
        "--format", "junit-xml", "--file", str(report), "--wait", "--timeout", "0", "--strict"
    )
    assert timed_out.exit_code == 5


def test_three_attempts_before_giving_up_then_success_on_retry(monkeypatch, report):
    calls = platform(monkeypatch, lambda r, n: httpx.Response(503) if n < 3 else accepted())

    result = run("--format", "junit-xml", "--file", str(report), "--strict")

    assert result.exit_code == 0
    assert len(calls) == 3
    assert all("<testsuite>" in c.content.decode() for c in calls), (
        "le fichier est renvoyé en entier"
    )


def test_network_errors_are_retried_then_exit_6(monkeypatch, report):
    def handler(request, n):
        raise httpx.ConnectError("connection refused")

    calls = platform(monkeypatch, handler)

    result = run("--format", "junit-xml", "--file", str(report), "--strict")

    assert result.exit_code == 6
    assert len(calls) == 4


def test_a_replay_is_reported(monkeypatch, report):
    platform(monkeypatch, lambda r, n: accepted(status=200))

    result = run("--format", "junit-xml", "--file", str(report), "--json")

    assert json.loads(result.output.strip().splitlines()[-1])["replay"] is True


@pytest.mark.parametrize(
    ("args", "env"),
    [
        (["--format", "junit-xml", "--file", "missing.xml"], ENV),
        (["--format", "word", "--file", "x"], ENV),
        (["--format", "junit-xml", "--file", "x"], {}),
    ],
    ids=["missing-file", "bad-format", "no-config"],
)
def test_invalid_configuration_gives_2_with_strict(args, env):
    result = CliRunner().invoke(main.app, ["upload", *args, "--strict"], env=env)

    assert result.exit_code == 2


def test_the_key_never_appears_in_the_output(monkeypatch, report):
    platform(monkeypatch, lambda r, n: httpx.Response(401, json={"code": "invalid_api_key"}))

    result = run("--format", "junit-xml", "--file", str(report), "--verbose", "--json")

    assert SECRET not in result.output
    assert "s" * 20 not in result.output


# Aucune exécution en cours connue (la CI de ce dépôt définit CI_PIPELINE_ID) : None retire
# la variable pour la durée de l'appel.
NO_RUN = {
    v: None
    for v in (
        "TEST_ANALYTICS_RUN_ID", "CI_PIPELINE_ID", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT",
        "BUILD_TAG", "BUILD_BUILDID",
    )
}  # fmt: skip


def test_the_final_report_is_attached_to_the_live_session(monkeypatch, report, tmp_path):
    calls = platform(monkeypatch, lambda request, n: accepted())
    session_file = tmp_path / ".test-analytics-live.json"
    session_file.write_text('{"live_session_id": "s-42", "external_run_id": "r"}')

    with_file = run("--format", "junit-xml", "--file", str(report),
                    "--live-session-file", str(session_file), env=ENV | NO_RUN)  # fmt: skip
    absent = tmp_path / "absent.json"
    missing = run("--format", "junit-xml", "--file", str(report),
                  "--live-session-file", str(absent), env=ENV | NO_RUN)  # fmt: skip

    assert with_file.exit_code == 0 and missing.exit_code == 0
    assert 'name="live_session_id"\r\n\r\ns-42' in calls[0].content.decode()
    assert "live_session_id" not in calls[1].content.decode()


def _attached(calls) -> bool:
    return 'name="live_session_id"' in calls[-1].content.decode()


def test_a_session_file_older_than_24_hours_is_ignored(monkeypatch, report, tmp_path):
    import os
    import time

    calls = platform(monkeypatch, lambda request, n: accepted())
    session_file = tmp_path / ".test-analytics-live.json"
    session_file.write_text('{"live_session_id": "s-old", "external_run_id": "r"}')
    old = time.time() - 25 * 3600
    os.utime(session_file, (old, old))

    result = run("--format", "junit-xml", "--file", str(report),
                 "--live-session-file", str(session_file), env=ENV | NO_RUN)  # fmt: skip

    assert result.exit_code == 0 and not _attached(calls)
    assert "plus de 24 h" in result.output


def test_a_session_file_of_another_run_is_ignored(monkeypatch, report, tmp_path):
    calls = platform(monkeypatch, lambda request, n: accepted())
    session_file = tmp_path / ".test-analytics-live.json"
    session_file.write_text('{"live_session_id": "s-1", "external_run_id": "run-1"}')

    other = run("--format", "junit-xml", "--file", str(report),
                "--live-session-file", str(session_file),
                env=ENV | NO_RUN | {"TEST_ANALYTICS_RUN_ID": "run-2"})  # fmt: skip
    other_attached = _attached(calls)
    same = run("--format", "junit-xml", "--file", str(report),
               "--live-session-file", str(session_file),
               env=ENV | NO_RUN | {"TEST_ANALYTICS_RUN_ID": "run-1"})  # fmt: skip

    assert other.exit_code == 0 and not other_attached
    assert "autre exécution (run-1)" in other.output
    assert same.exit_code == 0 and _attached(calls)
