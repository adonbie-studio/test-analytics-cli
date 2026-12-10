"""Plugin pytest de Test Analytics, chargé automatiquement mais inactif sans activation :

- mode live : `TEST_ANALYTICS_LIVE=1` ou `--ta-live` ;
- envoi automatique du rapport en fin de session : `TEST_ANALYTICS_UPLOAD=1` ou
  `--ta-upload` (sans CI, toutes formules) ; sans `--junitxml`, le rapport est écrit dans
  `test-analytics-junit.xml`.

L'identité envoyée est celle du rapport `--junitxml` de pytest (suite `junit_suite_name`,
`classname` et `name` calculés comme pytest), pour que la plateforme reconnaisse les mêmes
tests dans le live et dans le rapport final. Avec pytest-xdist, seul le contrôleur envoie :
il reçoit les résultats de tous les workers (`worker_id` = worker xdist).
"""

from __future__ import annotations

import os
import re
from typing import Any

import pytest

from test_analytics_cli import autoupload
from test_analytics_cli.live.client import LiveClient, from_env


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("test-analytics")
    group.addoption(
        "--ta-live",
        action="store_true",
        default=False,
        help="Suivre l'exécution en direct sur Test Analytics (équivaut à TEST_ANALYTICS_LIVE=1)",
    )
    group.addoption(
        "--ta-upload",
        action="store_true",
        default=False,
        help="Envoyer le rapport à Test Analytics en fin de session (TEST_ANALYTICS_UPLOAD=1)",
    )


DEFAULT_REPORT = "test-analytics-junit.xml"


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config) -> None:
    if hasattr(config, "workerinput"):
        return  # worker xdist : le contrôleur envoie pour tous
    if config.getoption("--ta-upload"):
        os.environ.setdefault("TEST_ANALYTICS_UPLOAD", "1")
    if autoupload.enabled():
        # Avant le plugin junitxml : sans --junitxml, il écrit quand même le rapport.
        if not config.option.xmlpath:
            config.option.xmlpath = DEFAULT_REPORT
        config.pluginmanager.register(UploadPlugin(config), "test_analytics_upload")
    if config.getoption("--ta-live"):
        os.environ.setdefault("TEST_ANALYTICS_LIVE", "1")
    client = from_env("PYTEST")
    if client is not None:
        config.pluginmanager.register(LivePlugin(config, client), "test_analytics_live_session")


def identity(nodeid: str, suite: str) -> tuple[dict[str, Any], str]:
    """Comme `_pytest.junitxml.mangle_test_address` : `tests/a.py::C::t[x]` →
    classname `tests.a.C`, name `t[x]`."""
    path, bracket, params = nodeid.partition("[")
    names = path.split("::")
    names[0] = re.sub(r"\.py$", "", names[0].replace("/", "."))
    names[-1] += bracket + params
    return {
        "suite_path": [suite],
        "classname": ".".join(names[:-1]) or None,
        "qualified_name": nodeid,
    }, names[-1]


class LivePlugin:
    def __init__(self, config: pytest.Config, client: LiveClient) -> None:
        self.client = client
        self.suite = config.getini("junit_suite_name") or "pytest"
        self.attempts: dict[str, int] = {}

    @pytest.hookimpl(trylast=True)
    def pytest_sessionstart(self, session: pytest.Session) -> None:
        try:
            self.client.start()
        except Exception:
            self.client.enabled = False

    def pytest_runtest_logstart(self, nodeid: str, location: Any) -> None:
        test, name = identity(nodeid, self.suite)
        self.client.test_started(name, attempt_no=self.attempts.get(nodeid, 0) + 1, **test)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        status = _status(report)
        if status is None:
            return
        test, name = identity(report.nodeid, self.suite)
        attempt = self.attempts.get(report.nodeid, 0) + 1
        if report.outcome == "rerun":  # pytest-rerunfailures : un essai de plus suivra
            self.attempts[report.nodeid] = attempt
        node = getattr(report, "node", None)
        worker = getattr(getattr(node, "gateway", None), "id", None)
        self.client.test_finished(
            name,
            status,
            attempt_no=attempt,
            duration_ms=round(report.duration * 1000),
            worker_id=worker or self.client.worker_id,
            **test,
        )

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        self.client.finish(expected_total=session.testscollected or None)


class UploadPlugin:
    def __init__(self, config: pytest.Config) -> None:
        self.config = config

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        """Après l'écriture du rapport JUnit (et la fin du live) : dépôt du rapport."""
        path = self.config.option.xmlpath
        if path and os.path.isfile(path):
            autoupload.send(path, "junit-xml", "PYTEST")


def _status(report: pytest.TestReport) -> str | None:
    """Statut normalisé comme le rapport JUnit de pytest ; None : rien à envoyer."""
    if report.when == "setup":
        if report.failed:
            return "ERROR"
        return "SKIPPED" if report.skipped else None
    if report.when == "call":
        if report.outcome == "rerun" or report.failed:
            return "FAILED"
        return "SKIPPED" if report.skipped else "PASSED"
    return "ERROR" if report.failed else None  # échec du teardown
