"""Envoi des rapports depuis un poste, sans CI : configuration `login`, contexte git, dossier
de rapports JUnit, commande `run`, envoi automatique des adaptateurs."""

import json
import os
import shutil
import stat
import subprocess
import sys

import httpx
import pytest
from typer.testing import CliRunner

from test_analytics_cli import autoupload, main, settings

# Copies des aides de test_upload.py, pour que chaque module de tests reste autonome.
SECRET = "ta_AbCdEfGh_" + "s" * 43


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


NO_ENV = {
    name: None
    for name in (
        "TEST_ANALYTICS_URL", "TEST_ANALYTICS_API_KEY", "TEST_ANALYTICS_RUN_ID", "CI_PIPELINE_ID",
        "GITHUB_RUN_ID", "BUILD_TAG", "BUILD_BUILDID",
    )
}  # fmt: skip


@pytest.fixture(autouse=True)
def config_file(monkeypatch, tmp_path):
    path = tmp_path / "config" / "config.json"
    monkeypatch.setenv("TEST_ANALYTICS_CONFIG", str(path))
    for name in NO_ENV:
        monkeypatch.setenv(name, "x")
        monkeypatch.delenv(name)
    return path


def _fields(request: httpx.Request) -> str:
    return request.content.decode(errors="replace")


def key_ok(request, n):
    if request.url.path == "/api/v1/api-keys/current":
        return httpx.Response(200, json={"project_id": "p-1", "scopes": ["ingestion:write"]})
    return accepted()


def test_login_saves_a_private_configuration_used_by_upload(monkeypatch, config_file, tmp_path):
    calls = platform(monkeypatch, key_ok)
    runner = CliRunner()
    report = tmp_path / "junit.xml"
    report.write_bytes(b"<testsuite><testcase name='t'/></testsuite>")

    logged = runner.invoke(main.app, ["login", "--url", "https://ta.example/"], input=f"{SECRET}\n")
    uploaded = runner.invoke(main.app, ["upload", "--format", "junit-xml", "--file", str(report)])
    logged_out = runner.invoke(main.app, ["logout"])

    assert logged.exit_code == 0, logged.output
    assert SECRET not in logged.output
    assert uploaded.exit_code == 0, uploaded.output
    assert calls[-1].headers["authorization"] == f"Bearer {SECRET}"
    assert str(calls[-1].url) == "https://ta.example/api/v1/ingestions"
    assert logged_out.exit_code == 0 and not config_file.exists()


@pytest.mark.skipif(sys.platform == "win32", reason="permissions POSIX")
def test_the_configuration_is_readable_by_its_owner_only(config_file):
    settings.save({"url": "https://ta.example", "api_key": SECRET})

    assert stat.S_IMODE(config_file.stat().st_mode) == 0o600
    assert json.loads(config_file.read_text())["api_key"] == SECRET


def test_a_refused_key_is_not_saved(monkeypatch, config_file):
    platform(monkeypatch, lambda request, n: httpx.Response(401, json={"code": "invalid_api_key"}))

    result = CliRunner().invoke(
        main.app, ["login", "--url", "https://ta.example", "--api-key", SECRET]
    )

    assert result.exit_code == int(main.Exit.DENIED) and not config_file.exists()


@pytest.mark.skipif(shutil.which("git") is None, reason="git absent")
def test_branch_and_commit_come_from_the_local_git_repository(monkeypatch, tmp_path):
    calls = platform(monkeypatch, lambda request, n: accepted())
    repo = tmp_path / "repo"
    repo.mkdir()
    for args in (
        ["init", "-q", "-b", "feature/paiement"],
        ["-c", "user.email=a@b.c", "-c", "user.name=A", "commit", "-q", "--allow-empty", "-m", "x"],
    ):
        subprocess.run(["git", *args], cwd=repo, check=True)  # noqa: S603, S607
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"],  # noqa: S607
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    (repo / "junit.xml").write_bytes(b"<testsuite><testcase name='t'/></testsuite>")
    monkeypatch.chdir(repo)

    result = CliRunner().invoke(
        main.app,
        ["upload", "--format", "junit-xml", "--file", "junit.xml",
         "--url", "https://ta.example", "--api-key", SECRET],
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    body = _fields(calls[0])
    assert 'name="branch"\r\n\r\nfeature/paiement' in body
    assert f'name="commit_sha"\r\n\r\n{commit}' in body


def test_a_folder_of_junit_reports_becomes_one_run(monkeypatch, tmp_path):
    calls = platform(monkeypatch, lambda request, n: accepted())
    reports = tmp_path / "surefire-reports"
    reports.mkdir()
    (reports / "TEST-a.xml").write_bytes(b"<testsuite name='a'><testcase name='t1'/></testsuite>")
    (reports / "TEST-b.xml").write_bytes(
        b"<testsuites><testsuite name='b'><testcase name='t2'/></testsuite></testsuites>"
    )

    result = CliRunner().invoke(
        main.app,
        ["upload", "--format", "junit-xml", "--file", str(reports),
         "--url", "https://ta.example", "--api-key", SECRET],
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    (call,) = calls
    body = _fields(call)
    assert "<testsuites>" in body and 'name="a"' in body and 'name="b"' in body
    assert "t1" in body and "t2" in body


def test_a_report_with_a_dtd_is_refused_before_any_upload(monkeypatch, tmp_path):
    """entités XML refusées, comme sur la plateforme."""
    calls = platform(monkeypatch, lambda request, n: accepted())
    reports = tmp_path / "reports"
    reports.mkdir()
    (reports / "TEST-a.xml").write_bytes(
        b"<?xml version='1.0'?><!DOCTYPE r [<!ENTITY a 'aaaaaaaaaa'>"
        b"<!ENTITY b '&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;'>]>"
        b"<testsuite name='&b;'><testcase name='t'/></testsuite>"
    )

    result = CliRunner().invoke(
        main.app,
        ["upload", "--format", "junit-xml", "--file", str(reports),
         "--url", "https://ta.example", "--api-key", SECRET],
    )  # fmt: skip

    assert result.exit_code == 0, "sans --strict, la CLI ne fait pas échouer la CI"
    assert "XML invalide" in result.output and "DTDForbidden" in result.output
    assert calls == []


def _command(code: int, report: str) -> list[str]:
    script = (
        f"open({report!r}, 'w').write(\"<testsuite><testcase name='t'/></testsuite>\");"
        f"import sys; sys.exit({code})"
    )
    return [sys.executable, "-c", script]


def test_run_executes_the_tests_then_sends_the_report_even_when_they_fail(monkeypatch, tmp_path):
    calls = platform(monkeypatch, lambda request, n: accepted())
    monkeypatch.setenv("TEST_ANALYTICS_URL", "https://ta.example")
    monkeypatch.setenv("TEST_ANALYTICS_API_KEY", SECRET)
    report = str(tmp_path / "junit.xml")

    result = CliRunner().invoke(
        main.app, ["run", "--format", "junit-xml", "--file", report, "--", *_command(3, report)]
    )

    assert result.exit_code == 3  # code de sortie des tests, inchangé
    assert len(calls) == 1 and str(calls[0].url).endswith("/api/v1/ingestions")


def test_run_keeps_the_test_result_when_the_upload_fails(monkeypatch, tmp_path):
    platform(monkeypatch, lambda request, n: httpx.Response(401, json={"code": "invalid_api_key"}))
    monkeypatch.setenv("TEST_ANALYTICS_URL", "https://ta.example")
    monkeypatch.setenv("TEST_ANALYTICS_API_KEY", SECRET)
    report = str(tmp_path / "junit.xml")
    runner = CliRunner()

    tolerant = runner.invoke(
        main.app, ["run", "--format", "junit-xml", "--file", report, "--", *_command(0, report)]
    )
    strict = runner.invoke(
        main.app,
        ["run", "--format", "junit-xml", "--file", report, "--strict", "--",
         *_command(0, report)],
    )  # fmt: skip

    assert tolerant.exit_code == 0 and "non envoyé" in tolerant.output
    assert strict.exit_code == int(main.Exit.DENIED)


def test_run_shares_a_run_id_and_sends_only_this_run_reports(monkeypatch, tmp_path):
    # Sans CI : la commande (JVM de Maven…) reçoit l'identifiant, son fichier de session est
    # reconnu ; un rapport d'une exécution précédente resté dans le dossier est écarté.
    calls = platform(monkeypatch, lambda request, n: accepted())
    monkeypatch.setenv("TEST_ANALYTICS_URL", "https://ta.example")
    monkeypatch.setenv("TEST_ANALYTICS_API_KEY", SECRET)
    monkeypatch.chdir(tmp_path)
    reports = tmp_path / "surefire-reports"
    reports.mkdir()
    old = reports / "TEST-old.xml"
    old.write_text("<testsuite name='old'><testcase name='ancien'/></testsuite>")
    os.utime(old, (1_000_000_000, 1_000_000_000))
    script = (
        "import json, os;"
        "open('surefire-reports/TEST-new.xml', 'w')"
        ".write(\"<testsuite name='new'><testcase name='nouveau'/></testsuite>\");"
        "json.dump({'live_session_id': 'l-1',"
        " 'external_run_id': os.environ['TEST_ANALYTICS_RUN_ID']},"
        " open('.test-analytics-live.json', 'w'))"
    )

    result = CliRunner().invoke(
        main.app,
        ["run", "--format", "junit-xml", "--file", "surefire-reports", "--",
         sys.executable, "-c", script],
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    body = _fields(calls[0])
    assert "nouveau" in body and "ancien" not in body
    assert 'name="live_session_id"\r\n\r\nl-1' in body


def test_run_needs_a_command():
    result = CliRunner().invoke(main.app, ["run", "--format", "junit-xml", "--file", "r.xml"])

    assert result.exit_code == int(main.Exit.CONFIG)


def test_the_adapters_upload_never_raises(monkeypatch, tmp_path):
    platform(monkeypatch, lambda request, n: httpx.Response(500))
    monkeypatch.setattr(main.time, "sleep", lambda _s: None)
    monkeypatch.setenv("TEST_ANALYTICS_URL", "https://ta.example")
    monkeypatch.setenv("TEST_ANALYTICS_API_KEY", SECRET)
    report = tmp_path / "junit.xml"
    report.write_bytes(b"<testsuite/>")

    assert autoupload.send(report, "junit-xml", "PYTEST") is None
    assert autoupload.send(tmp_path / "absent.xml", "junit-xml", "PYTEST") is None
    os.environ.pop("TEST_ANALYTICS_UPLOAD", None)
    assert autoupload.enabled() is False
