"""Client live commun : ouverture de session, envoi des événements par lots.

- Les appels des frameworks (`test_started`, `test_finished`) ne font que mettre l'événement
  dans un tampon borné ; un fil d'arrière-plan l'envoie par lots compressés (gzip).
- Nouvel essai avec attente croissante et aléatoire, `Retry-After` respecté ; délais courts.
- Après des échecs répétés, ou si la plateforme refuse la session, le client se désactive avec
  un avertissement : les tests continuent, le rapport final sera déposé normalement.
- La clé API n'apparaît jamais dans les journaux.
"""

from __future__ import annotations

import contextlib
import gzip
import json
import logging
import os
import random
import socket
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx

logger = logging.getLogger("test_analytics_cli.live")

STATUSES = ("PASSED", "FAILED", "ERROR", "BROKEN", "SKIPPED")
SESSION_FILE = ".test-analytics-live.json"
# Transport HTTP remplaçable dans les tests (application réelle, panne simulée).
TRANSPORT: httpx.BaseTransport | None = None


class LiveClient:
    # Routes et forme des lots ; le client de performance envoie des fenêtres.
    OPEN_PATH = "/api/v1/projects/{project_id}/live-sessions"
    BATCH_PATH = "/api/v1/live-sessions/{session_id}/events"
    BATCH_KEY = "events"
    BATCH_LIMIT = "max_batch_events"

    def __init__(
        self,
        url: str,
        api_key: str,
        external_run_id: str,
        *,
        project_id: str | None = None,
        branch: str | None = None,
        build_id: str | None = None,
        commit_sha: str | None = None,
        environment: str | None = None,
        framework: str | None = None,
        worker_id: str | None = None,
        session_file: str | None = SESSION_FILE,
        timeout: float = 2.0,
        batch_size: int = 200,
        max_buffer: int = 10_000,
        flush_interval: float = 1.0,
        max_attempts: int = 3,
        max_failures: int = 5,
        finish_timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.external_run_id = external_run_id
        self.project_id = project_id
        self.worker_id = worker_id or f"pid-{os.getpid()}"
        self.session_id: str | None = None
        self.enabled = True
        self.dropped = 0
        self._open_body = {
            "external_run_id": external_run_id,
            "branch": branch,
            "build_id": build_id,
            "commit_sha": commit_sha,
            "environment": environment,
            "framework": framework,
        }
        self._session_file = session_file
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._max_attempts = max_attempts
        self._max_failures = max_failures
        self._finish_timeout = finish_timeout
        self._sleep = sleep
        self._buffer: deque[dict[str, Any]] = deque()
        self._max_buffer = max_buffer
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._failures = 0
        self._sequence = 0
        self._prefix = uuid.uuid4().hex[:12]
        self._heartbeat_s = 30.0
        self._thread: threading.Thread | None = None
        self._http = httpx.Client(
            base_url=url.rstrip("/"),
            headers={"Authorization": f"Bearer {api_key}", "User-Agent": "test-analytics-live"},
            timeout=timeout,
            transport=transport or TRANSPORT,
        )

    # API des adaptateurs

    def start(self) -> bool:
        """Ouvre (ou retrouve, pour un autre worker) la session ; False si le live est
        indisponible : le client reste alors inactif."""
        try:
            if self.project_id is None:
                response = self._call("GET", "/api/v1/api-keys/current")
                self.project_id = response.json()["project_id"]
            body = {k: v for k, v in self._open_body.items() if v}
            response = self._call(
                "POST", self.OPEN_PATH.format(project_id=self.project_id), json=body
            )
            opened = response.json()
            self.session_id = opened["id"]
            self._batch_size = min(self._batch_size, opened.get(self.BATCH_LIMIT, 500))
            self._heartbeat_s = float(opened.get("heartbeat_interval_s", 30))
        except Exception as error:
            self._disable(f"ouverture de la session live impossible ({_reason(error)})")
            self._remove_stale_session_file()
            return False
        self._write_session_file()
        self._thread = threading.Thread(target=self._run, name="test-analytics-live", daemon=True)
        self._thread.start()
        return True

    def test_started(self, name: str, **test: Any) -> None:
        self._push("TEST_STARTED", {"name": name, **test})

    def test_finished(self, name: str, status: str, **test: Any) -> None:
        if status not in STATUSES:
            status = "BROKEN"
        self._push("TEST_FINISHED", {"name": name, "status": status, **test})

    def flush(self, timeout: float = 5.0) -> None:
        """Envoie le tampon sans attendre le prochain cycle (au plus `timeout` secondes)."""
        deadline = time.monotonic() + timeout
        while self.enabled and self._pending() and time.monotonic() < deadline:
            self._wake.set()
            self._sleep(0.05)

    def finish(self, expected_total: int | None = None) -> None:
        """Signale la fin de l'exécution, vide le tampon et arrête le fil (borné dans le
        temps : la fin de la pipeline n'attend jamais le live)."""
        if self.session_id is not None and self.enabled:
            event: dict[str, Any] = {"event_id": self._event_id(), "type": "RUN_FINISHED"}
            if expected_total is not None:
                event["expected_total"] = expected_total
            with self._lock:
                self._buffer.append(event)
            self.flush(self._finish_timeout)
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self._http.close()

    # Fonctionnement interne

    def _push(self, kind: str, test: dict[str, Any]) -> None:
        if not self.enabled:
            return
        test.setdefault("worker_id", self.worker_id)
        event = {"event_id": self._event_id(), "type": kind, "test": _clean(test)}
        with self._lock:
            if len(self._buffer) >= self._max_buffer:
                # tampon plein : les plus anciens sont écartés (le rapport final reste complet)
                self._buffer.popleft()
                self.dropped += 1
            self._buffer.append(event)
            full = len(self._buffer) >= self._batch_size
        if full:
            self._wake.set()

    def _event_id(self) -> str:
        with self._lock:
            self._sequence += 1
            return f"{self.worker_id}-{self._prefix}-{self._sequence}"

    def _pending(self) -> int:
        with self._lock:
            return len(self._buffer)

    def _run(self) -> None:
        last_sent = time.monotonic()
        while self.enabled:
            self._wake.wait(self._flush_interval)
            self._wake.clear()
            if self._send_batch():
                last_sent = time.monotonic()
            elif time.monotonic() - last_sent >= self._heartbeat_s:
                self._heartbeat()
                last_sent = time.monotonic()
            if self._stop.is_set() and not self._pending():
                return

    def _send_batch(self) -> bool:
        with self._lock:
            batch = [self._buffer[i] for i in range(min(self._batch_size, len(self._buffer)))]
        if not batch:
            return False
        body = gzip.compress(json.dumps({"schema_version": 1, self.BATCH_KEY: batch}).encode())
        try:
            self._call(
                "POST",
                self.BATCH_PATH.format(session_id=self.session_id),
                content=body,
                headers={"Content-Type": "application/json", "Content-Encoding": "gzip"},
            )
        except _Refused as refused:
            self._disable(f"session refusée ({refused})")
            return False
        except Exception as error:
            self._failures += 1
            if self._failures >= self._max_failures:
                self._disable(f"plateforme injoignable ({_reason(error)})")
            return False
        self._failures = 0
        with self._lock:
            for _ in batch:
                if self._buffer:
                    self._buffer.popleft()
        return True

    def _heartbeat(self) -> None:
        try:
            self._call("POST", f"/api/v1/live-sessions/{self.session_id}/heartbeat")
        except _Refused as refused:
            self._disable(f"session refusée ({refused})")
        except Exception as error:
            logger.debug("heartbeat live en échec : %s", _reason(error))

    def _call(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """Requête avec nouveaux essais (attente croissante et aléatoire) ; lève `_Refused`
        pour un refus définitif (4xx autre que 429)."""
        last: Exception | None = None
        for attempt in range(self._max_attempts):
            try:
                response = self._http.request(method, path, **kwargs)
            except httpx.HTTPError as error:
                last = error
            else:
                if response.status_code < 400:
                    return response
                if response.status_code != 429 and response.status_code < 500:
                    raise _Refused(_code(response))
                last = RuntimeError(f"HTTP {response.status_code}")
                retry_after = response.headers.get("retry-after", "")
                if retry_after.isdigit():
                    self._sleep(min(float(retry_after), 10.0))
                    continue
            if attempt + 1 < self._max_attempts:
                self._sleep(min(4.0, 0.25 * 2**attempt) * random.uniform(0.5, 1.5))  # noqa: S311 (attente, pas de secret)
        raise last or RuntimeError("échec")

    def _disable(self, reason: str) -> None:
        if self.enabled:
            logger.warning("Live Test Analytics désactivé : %s ; le rapport final suffit.", reason)
        self.enabled = False
        with self._lock:
            self._buffer.clear()

    def _remove_stale_session_file(self) -> None:
        """Sans session pour cette exécution, un fichier d'une exécution précédente ne doit
        pas rattacher le rapport final à une ancienne session."""
        if self._session_file:
            with contextlib.suppress(OSError):
                Path(self._session_file).unlink(missing_ok=True)

    def _write_session_file(self) -> None:
        if not self._session_file:
            return
        with contextlib.suppress(OSError):
            Path(self._session_file).write_text(
                json.dumps(
                    {"live_session_id": self.session_id, "external_run_id": self.external_run_id}
                )
            )


class _Refused(Exception):
    pass


def _code(response: httpx.Response) -> str:
    try:
        return str(response.json().get("code") or response.status_code)
    except ValueError:
        return str(response.status_code)


def _reason(error: Exception) -> str:
    return type(error).__name__ if not isinstance(error, (_Refused, RuntimeError)) else str(error)


def _clean(test: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in test.items() if v is not None and v != []}


# Identifiant de l'exécution commun à tous les workers d'une même pipeline.
_RUN_ID_VARIABLES = (
    "TEST_ANALYTICS_RUN_ID",
    "CI_PIPELINE_ID",  # GitLab
    "GITHUB_RUN_ID",  # GitHub Actions
    "BUILD_TAG",  # Jenkins
    "BUILD_BUILDID",  # Azure DevOps
)


def local_run_id() -> str:
    """Identifiant d'une exécution locale (poste, terminal) : machine, heure UTC, aléa. Deux
    exécutions indépendantes n'ont jamais le même."""
    host = "".join(c if c.isalnum() or c in "-_" else "-" for c in socket.gethostname())[:40]
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    return f"local-{host or 'poste'}-{stamp}-{uuid.uuid4().hex[:6]}"


def _resumed_run_id(session_file: str | None) -> str | None:
    """Reprise explicite (`TEST_ANALYTICS_LIVE_RESUME=1`) : l'exécution du fichier de
    session ; la même ouverture retrouve la session existante."""
    if not session_file:
        return None
    with contextlib.suppress(OSError, ValueError, AttributeError):
        return json.loads(Path(session_file).read_text()).get("external_run_id")
    return None


def current_run_id(env: dict[str, str] | None = None) -> str | None:
    """Identifiant de l'exécution en cours (TEST_ANALYTICS_RUN_ID ou CI), sans en générer."""
    env = os.environ if env is None else env
    run_id = next((env[v] for v in _RUN_ID_VARIABLES if env.get(v)), None)
    if run_id and env.get("GITHUB_RUN_ATTEMPT") and not env.get("TEST_ANALYTICS_RUN_ID"):
        run_id = f"{run_id}-{env['GITHUB_RUN_ATTEMPT']}"
    return run_id


def from_env(
    framework: str | None, *, client_class: type[LiveClient] | None = None, **overrides: Any
) -> LiveClient | None:
    """Client configuré par l'environnement ; None si le live n'est pas demandé
    (`TEST_ANALYTICS_LIVE=1`) ou si la configuration est incomplète.

    Identifiant d'exécution : `TEST_ANALYTICS_RUN_ID`, sinon celui de la CI, sinon (poste
    local, sans CI) celui du fichier de session si `TEST_ANALYTICS_LIVE_RESUME=1`, sinon un
    identifiant local généré. Il est alors posé dans `TEST_ANALYTICS_RUN_ID` pour que les
    processus lancés par cette exécution (workers) partagent la même session."""
    env = os.environ
    if env.get("TEST_ANALYTICS_LIVE", "").lower() not in ("1", "true", "yes"):
        return None
    url, key = env.get("TEST_ANALYTICS_URL"), env.get("TEST_ANALYTICS_API_KEY")
    session_file = env.get("TEST_ANALYTICS_LIVE_SESSION_FILE", SESSION_FILE)
    run_id = current_run_id(env)
    if not (url and key):
        logger.warning("Live Test Analytics ignoré : URL ou clé API manquante.")
        return None
    if run_id is None:
        resume = env.get("TEST_ANALYTICS_LIVE_RESUME", "").lower() in ("1", "true", "yes")
        run_id = (_resumed_run_id(session_file) if resume else None) or local_run_id()
        env["TEST_ANALYTICS_RUN_ID"] = run_id
        logger.info("Live Test Analytics : exécution locale %s", run_id)
    return (client_class or LiveClient)(
        url,
        key,
        run_id,
        project_id=env.get("TEST_ANALYTICS_PROJECT"),
        branch=env.get("TEST_ANALYTICS_BRANCH")
        or env.get("CI_COMMIT_REF_NAME")
        or env.get("GITHUB_REF_NAME"),
        build_id=env.get("TEST_ANALYTICS_BUILD_ID"),
        commit_sha=env.get("TEST_ANALYTICS_COMMIT")
        or env.get("CI_COMMIT_SHA")
        or env.get("GITHUB_SHA"),
        environment=env.get("TEST_ANALYTICS_ENVIRONMENT"),
        framework=framework,
        session_file=session_file,
        **overrides,
    )
