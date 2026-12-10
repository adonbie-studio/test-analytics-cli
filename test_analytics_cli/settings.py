"""Configuration locale de la CLI et contexte git, pour un usage sans CI/CD.

`test-analytics login` enregistre l'URL de la plateforme et la clé API du projet dans
`~/.config/test-analytics/config.json` (`%APPDATA%\\test-analytics\\config.json` sous Windows,
ou `TEST_ANALYTICS_CONFIG`), lisible du seul utilisateur (0600). Les options et les variables
d'environnement l'emportent toujours sur ce fichier. Sans CI, la branche et le commit sont lus
dans le dépôt git courant.
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

CI_VARIABLES = ("CI", "GITLAB_CI", "GITHUB_ACTIONS", "JENKINS_URL", "TF_BUILD", "BUILDKITE")


def config_path() -> Path:
    if explicit := os.environ.get("TEST_ANALYTICS_CONFIG"):
        return Path(explicit)
    if sys.platform == "win32" and os.environ.get("APPDATA"):
        base = Path(os.environ["APPDATA"])
    else:
        base = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    return base / "test-analytics" / "config.json"


def load() -> dict[str, Any]:
    with contextlib.suppress(OSError, ValueError):
        content = json.loads(config_path().read_text())
        if isinstance(content, dict):
            return content
    return {}


def save(values: dict[str, Any]) -> Path:
    path = config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    # Créé directement en 0600 : la clé API n'est jamais lisible par un autre compte.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(values, stream, indent=2)
    with contextlib.suppress(OSError):
        path.chmod(0o600)
    return path


def forget() -> bool:
    path = config_path()
    if not path.exists():
        return False
    path.unlink()
    return True


ENV_NAMES = {"url": "TEST_ANALYTICS_URL", "api_key": "TEST_ANALYTICS_API_KEY"}


def resolve(value: str | None, key: str) -> str | None:
    """Option, sinon variable d'environnement, sinon le fichier de configuration."""
    return value or os.environ.get(ENV_NAMES.get(key, "")) or load().get(key) or None


def in_ci() -> bool:
    return any(os.environ.get(name) for name in CI_VARIABLES)


def _git(*args: str) -> str | None:
    try:
        # Commande fixe, arguments écrits ici : rien ne vient de l'utilisateur.
        result = subprocess.run(  # noqa: S603
            ["git", *args],  # noqa: S607 - git cherché dans le PATH, comme en ligne de commande
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    value = result.stdout.strip()
    return value if result.returncode == 0 and value else None


def git_context() -> tuple[str | None, str | None]:
    """(branche, commit) du dépôt git courant ; None hors dépôt, ou en HEAD détachée pour la
    branche."""
    branch = _git("rev-parse", "--abbrev-ref", "HEAD")
    return (None if branch == "HEAD" else branch), _git("rev-parse", "HEAD")
