"""Commande deploy, avec une plateforme simulée (httpx.MockTransport)."""

import json

import httpx
from typer.testing import CliRunner

from test_analytics_cli import main

SECRET = "ta_AbCdEfGh_" + "s" * 43
ENV = {"TEST_ANALYTICS_URL": "https://ta.example", "TEST_ANALYTICS_API_KEY": SECRET}


def platform(monkeypatch, response: httpx.Response):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return response

    monkeypatch.setattr(main, "TRANSPORT", httpx.MockTransport(handler))
    return calls


def run(*args):
    return CliRunner().invoke(
        main.app,
        ["deploy", "--environment", "production", "--version", "2.4.0", *args],
        env=ENV,
    )


def test_a_deployment_is_declared(monkeypatch):
    calls = platform(monkeypatch, httpx.Response(201, json={"id": "d-1"}))

    result = run(
        "--commit", "a3f9c1e", "--deployed-at", "2026-10-30T10:00:00+00:00",
        "--pipeline-url", "https://ci.example/1",
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    assert "Déploiement 2.4.0 en production enregistré (d-1)" in result.output
    request = calls[0]
    assert request.url.path == "/api/v1/deployments"
    assert json.loads(request.content) == {
        "environment": "production",
        "version": "2.4.0",
        "commit_sha": "a3f9c1e",
        "deployed_at": "2026-10-30T10:00:00+00:00",
        "pipeline_url": "https://ci.example/1",
    }


def test_a_replay_is_reported_as_already_recorded(monkeypatch):
    platform(monkeypatch, httpx.Response(200, json={"id": "d-1"}))

    result = run("--json")

    assert result.exit_code == 0
    assert json.loads(result.output) == {
        "environment": "production",
        "version": "2.4.0",
        "deployment_id": "d-1",
        "created": False,
        "exit_code": 0,
    }


def test_a_missing_scope_fails_only_with_strict(monkeypatch):
    denied = httpx.Response(403, json={"code": "insufficient_scope", "detail": "Scope manquant"})
    platform(monkeypatch, denied)

    tolerated = run()
    strict = run("--strict")

    assert tolerated.exit_code == 0
    assert strict.exit_code == 3 and "Accès refusé : Scope manquant" in strict.output
