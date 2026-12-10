"""Commande gate, avec une plateforme simulée (httpx.MockTransport)."""

import json

import httpx
import pytest
from typer.testing import CliRunner

from test_analytics_cli import main

SECRET = "ta_AbCdEfGh_" + "s" * 43
ENV = {"TEST_ANALYTICS_URL": "https://ta.example", "TEST_ANALYTICS_API_KEY": SECRET}
EVALUATE = "/api/v1/projects/p-1/quality-gate/evaluate"


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(main.time, "sleep", lambda _s: None)


def platform(monkeypatch, verdicts):
    """Clé du projet p-1 ; chaque évaluation renvoie le verdict suivant de la liste."""
    calls = []
    pending = iter(verdicts)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if request.url.path == "/api/v1/api-keys/current":
            return httpx.Response(200, json={"project_id": "p-1"})
        verdict = next(pending)
        if isinstance(verdict, httpx.Response):
            return verdict
        reasons = ["Taux de réussite 80,0 % (8 / 10 tests exécutés) inférieur au minimum 95,0 %."]
        return httpx.Response(
            200, json={"status": verdict, "reasons": reasons if verdict == "FAIL" else []}
        )

    monkeypatch.setattr(main, "TRANSPORT", httpx.MockTransport(handler))
    return calls


def run(*args, env=ENV):
    return CliRunner().invoke(main.app, ["gate", "--build-id", "1842", *args], env=env)


def test_a_passing_gate_exits_0(monkeypatch):
    calls = platform(monkeypatch, ["PASS"])

    result = run()

    assert result.exit_code == 0, result.output
    assert "Quality gate du build 1842 : PASS" in result.output
    evaluate = calls[-1]
    assert evaluate.url.path == EVALUATE
    assert evaluate.url.params["build_id"] == "1842"
    assert evaluate.headers["authorization"] == f"Bearer {SECRET}"


def test_a_failing_gate_exits_10_even_without_strict(monkeypatch):
    platform(monkeypatch, ["FAIL"])

    result = run()

    assert result.exit_code == 10
    assert "inférieur au minimum 95,0 %" in result.output


def test_the_gate_waits_for_pending_ingestions(monkeypatch):
    calls = platform(monkeypatch, ["PENDING", "PENDING", "PASS"])

    result = run()

    assert result.exit_code == 0
    assert sum(c.url.path == EVALUATE for c in calls) == 3


def test_waiting_too_long_is_a_tolerated_timeout(monkeypatch):
    platform(monkeypatch, ["PENDING"] * 5)
    monkeypatch.setattr(main.time, "monotonic", iter([0, 0, 1000, 1000, 1000]).__next__)

    tolerated = run("--timeout", "10")

    assert tolerated.exit_code == 0
    assert "Délai de 10 s dépassé" in tolerated.output


def test_the_project_option_skips_the_key_lookup(monkeypatch):
    calls = platform(monkeypatch, ["PASS"])

    run("--project", "p-1", "--base-build-id", "1841")

    assert [c.url.path for c in calls] == [EVALUATE]
    assert calls[0].url.params["base_build_id"] == "1841"


@pytest.mark.parametrize(("response", "code"), [
    (httpx.Response(403, json={"code": "insufficient_scope", "detail": "scope"}), 3),
    (httpx.Response(404, json={"code": "build_not_found", "detail": "Aucun build"}), 2),
])  # fmt: skip
def test_errors_are_tolerated_unless_strict(monkeypatch, response, code):
    platform(monkeypatch, [response, response])

    tolerated = run()
    strict = run("--strict")

    assert tolerated.exit_code == 0
    assert strict.exit_code == code


def test_json_output_contains_the_evaluation(monkeypatch):
    platform(monkeypatch, ["FAIL"])

    result = run("--json")

    payload = json.loads(result.stdout.strip().splitlines()[-1])
    assert payload["exit_code"] == 10
    assert payload["evaluation"]["status"] == "FAIL"
    assert payload["error"]["reasons"]


def test_the_key_is_never_printed(monkeypatch):
    platform(monkeypatch, ["FAIL"])

    result = run("--verbose")

    assert SECRET not in result.output


def test_a_build_not_validated_in_the_previous_environment_exits_10_at_once(monkeypatch):
    not_validated = httpx.Response(
        200,
        json={
            "status": "PENDING",
            "reasons": ["Build non validé en preproduction."],
            "promotion": {"chain": ["recette", "preproduction", "production"],
                          "previous_environment": "preproduction", "status": "NOT_VALIDATED"},
        },
    )  # fmt: skip
    calls = platform(monkeypatch, [not_validated])

    result = run("--env", "production")

    assert result.exit_code == 10, result.output
    assert "Build non validé en preproduction." in result.output
    assert calls[-1].url.params["environment"] == "production"
    assert len([c for c in calls if c.url.path == EVALUATE]) == 1  # pas d'attente inutile
