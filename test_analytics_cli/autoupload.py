"""Envoi automatique du rapport final par les adaptateurs, sans CI ni commande à part.

Activé par `TEST_ANALYTICS_UPLOAD=1` (ou `--ta-upload` pour pytest) : à la fin de l'exécution,
l'adaptateur dépose le rapport que l'outil vient d'écrire, avec la configuration de la CLI
(`test-analytics login`, ou TEST_ANALYTICS_URL / TEST_ANALYTICS_API_KEY). Indépendant du
mode live, donc disponible pour toutes les formules ; si une session live existe, le rapport
la finalise. Un échec d'envoi est signalé mais ne change jamais le résultat des tests.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

logger = logging.getLogger("test_analytics_cli.upload")


def enabled() -> bool:
    return os.environ.get("TEST_ANALYTICS_UPLOAD", "").lower() in ("1", "true", "yes")


def send(path: str | Path, report_format: str, framework: str) -> str | None:
    """Dépose le rapport ; renvoie l'identifiant d'ingestion, ou None en cas d'échec."""
    from test_analytics_cli import main

    session_file = os.environ.get("TEST_ANALYTICS_LIVE_SESSION_FILE", ".test-analytics-live.json")
    fields = {
        "environment": os.environ.get("TEST_ANALYTICS_ENVIRONMENT"),
        "build_id": os.environ.get("TEST_ANALYTICS_BUILD_ID"),
        "branch": os.environ.get("TEST_ANALYTICS_BRANCH"),
        "commit_sha": os.environ.get("TEST_ANALYTICS_COMMIT"),
        "project_id": os.environ.get("TEST_ANALYTICS_PROJECT"),
        "framework": framework.lower(),
    }
    try:
        result = main.send_report(
            main.Output(as_json=True, verbose=False),
            os.environ.get("TEST_ANALYTICS_URL"),
            os.environ.get("TEST_ANALYTICS_API_KEY"),
            Path(path),
            report_format,
            fields,
            live_session_file=Path(session_file) if session_file else None,
        )
    except main.CliError as error:
        logger.warning("Rapport non envoyé à Test Analytics : %s", error.message)
        return None
    except Exception as error:  # l'envoi ne doit jamais casser l'exécution des tests
        logger.warning("Rapport non envoyé à Test Analytics : %s", type(error).__name__)
        return None
    logger.warning("Rapport envoyé à Test Analytics : ingestion %s", result.get("ingestion_id"))
    return result.get("ingestion_id")
