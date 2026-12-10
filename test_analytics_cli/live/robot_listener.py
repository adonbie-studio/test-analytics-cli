"""Listener Robot Framework du mode live, API version 3.

    robot --listener test_analytics_cli.live.robot_listener.LiveListener tests/
    pabot --listener test_analytics_cli.live.robot_listener.LiveListener tests/

Mode live avec `TEST_ANALYTICS_LIVE=1` ; envoi automatique de `output.xml` dès que Robot l'a
écrit avec `TEST_ANALYTICS_UPLOAD=1` (sans CI, toutes formules). Avec Pabot, chaque
processus écrit son propre `output.xml` : déposez le rapport fusionné par Pabot
(`test-analytics run … -- pabot …`), l'envoi automatique y est désactivé.

L'identité envoyée est celle du rapport `output.xml` : chaîne des noms de suites depuis la
suite racine, nom du test, fichier relatif au répertoire de la suite racine. Avec Pabot,
chaque processus rejoint la même session live (même identifiant d'exécution).
"""

from __future__ import annotations

import os
from pathlib import PurePosixPath
from typing import Any

from test_analytics_cli import autoupload
from test_analytics_cli.live.client import from_env

_STATUSES = {"PASS": "PASSED", "FAIL": "FAILED", "SKIP": "SKIPPED", "NOT RUN": "SKIPPED"}


class LiveListener:
    ROBOT_LISTENER_API_VERSION = 3

    def __init__(self) -> None:
        self.client = from_env("ROBOT", worker_id=os.environ.get("PABOTEXECUTIONPOOLID"))
        self.root: PurePosixPath | None = None
        self.started = False
        self.total: int | None = None

    def start_suite(self, data: Any, result: Any) -> None:
        if self.client is None or self.started:
            return
        self.started = True
        source = str(data.source or "").replace("\\", "/")
        if source:
            path = PurePosixPath(source)
            self.root = path if not path.suffix else path.parent
        self.total = getattr(data, "test_count", None)
        try:
            self.client.start()
        except Exception:
            self.client.enabled = False

    def start_test(self, data: Any, result: Any) -> None:
        if self.client is not None:
            self.client.test_started(data.name, **self._test(data))

    def end_test(self, data: Any, result: Any) -> None:
        if self.client is None:
            return
        duration = getattr(result, "elapsedtime", None)
        if duration is None and getattr(result, "elapsed_time", None) is not None:
            duration = round(result.elapsed_time.total_seconds() * 1000)
        self.client.test_finished(
            data.name,
            _STATUSES.get(result.status, "BROKEN"),
            duration_ms=duration,
            **self._test(data),
        )

    def _finish_live(self) -> None:
        if self.client is not None:
            self.client.finish(expected_total=self.total)
            self.client = None

    def output_file(self, path: Any) -> None:
        """`output.xml` écrit : fin du live d'abord (ses derniers événements avant la
        finalisation), puis dépôt du rapport si demandé."""
        self._finish_live()
        if not autoupload.enabled():
            return
        if os.environ.get("PABOTEXECUTIONPOOLID"):
            return  # processus Pabot : le rapport fusionné est déposé à part
        autoupload.send(str(path), "robot-xml", "ROBOT")

    def close(self) -> None:
        self._finish_live()

    def _test(self, data: Any) -> dict[str, Any]:
        suites, parent = [], data.parent
        while parent is not None:
            suites.append(parent.name)
            parent = parent.parent
        return {
            "suite_path": list(reversed(suites)),
            "source_path": self._relative(data.source),
            "qualified_name": getattr(data, "longname", None) or data.name,
        }

    def _relative(self, source: Any) -> str | None:
        """Comme le parseur Robot : chemin relatif à la suite racine."""
        if not source:
            return None
        path = PurePosixPath(str(source).replace("\\", "/"))
        if self.root is not None and path.is_relative_to(self.root):
            relative = path.relative_to(self.root)
            return str(relative) if str(relative) != "." else path.name
        return path.name
