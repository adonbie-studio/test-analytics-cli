"""CLI test-analytics : dépose un rapport de tests, interroge le quality gate et déclare les
déploiements depuis la CI.

Configuration par TEST_ANALYTICS_URL, TEST_ANALYTICS_API_KEY et TEST_ANALYTICS_PROJECT ; les
options de la ligne de commande l'emportent. Par défaut, une erreur technique ne fait pas
échouer la pipeline (code 0 avec avertissement) ; avec --strict, le code d'erreur est renvoyé.
Un quality gate négatif renvoie toujours 10 : c'est sa raison d'être.
La clé API n'est jamais affichée, même avec --verbose.
"""

import json
import os
import time
from enum import IntEnum
from pathlib import Path
from typing import Annotated, Any

import httpx
import typer

from test_analytics_cli import __version__, settings
from test_analytics_cli.live import performance as performance_live
from test_analytics_cli.live.client import current_run_id

app = typer.Typer(
    help="Dépose des rapports de tests sur Test Analytics Platform.", no_args_is_help=True
)

# Transport HTTP remplaçable dans les tests (httpx.MockTransport, application réelle).
TRANSPORT: httpx.BaseTransport | None = None
RETRY_DELAYS = (1.0, 2.0, 4.0)
POLL_INTERVAL = 2.0
FINAL_STATUSES = {"COMPLETED", "FAILED", "REJECTED"}
FORMATS = (
    "robot-xml",
    "junit-xml",
    "playwright-json",
    "cucumber-json",
    "allure-results",
    "jmeter-jtl",
    "k6-json",
    "cobertura",
    "jacoco",
    "lcov",
    "auto",
)


class Exit(IntEnum):
    OK = 0
    CONFIG = 2
    DENIED = 3
    REJECTED = 4
    FAILED = 5
    UNREACHABLE = 6
    GATE_FAILED = 10


class CliError(Exception):
    def __init__(self, code: Exit, message: str, **details: Any) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details


class Output:
    def __init__(self, as_json: bool, verbose: bool) -> None:
        self.as_json = as_json
        self.verbose = verbose

    def info(self, message: str) -> None:
        if not self.as_json:
            typer.echo(message)

    def debug(self, message: str) -> None:
        if self.verbose:
            typer.echo(f"[debug] {message}", err=True)

    def warn(self, message: str) -> None:
        typer.echo(f"Avertissement : {message}", err=True)

    def result(self, payload: dict[str, Any]) -> None:
        if self.as_json:
            typer.echo(json.dumps(payload, ensure_ascii=False))


def _version(value: bool) -> None:
    if value:
        typer.echo(__version__)
        raise typer.Exit()


@app.callback()
def main(
    version: Annotated[
        bool,
        typer.Option("--version", callback=_version, is_eager=True, help="Affiche la version."),
    ] = False,
) -> None:
    pass


def _request(
    client: httpx.Client, out: Output, method: str, url: str, **kwargs: Any
) -> httpx.Response:
    """Requête avec 3 essais sur erreur réseau, 5xx ou 429 (Retry-After respecté)."""
    last_error = "plateforme injoignable"
    for attempt, delay in enumerate((*RETRY_DELAYS, None), start=1):
        try:
            response = client.request(method, url, **kwargs)
        except httpx.TransportError as error:
            last_error = f"{type(error).__name__}: {error}"
            out.debug(f"{method} {url} : essai {attempt} en échec ({last_error})")
        else:
            out.debug(f"{method} {url} : HTTP {response.status_code} (essai {attempt})")
            if response.status_code < 500 and response.status_code != 429:
                return response
            last_error = f"HTTP {response.status_code}"
            retry_after = response.headers.get("retry-after", "")
            if delay is not None and retry_after.isdigit():
                delay = min(float(retry_after), 60.0)
        if delay is None:
            break
        time.sleep(delay)
        # Les fichiers sont relus depuis le début à chaque essai.
        for _, (_, stream, _) in (kwargs.get("files") or {}).items():
            stream.seek(0)
    raise CliError(Exit.UNREACHABLE, f"Plateforme injoignable après 3 essais ({last_error}).")


def _problem(response: httpx.Response) -> dict[str, Any]:
    try:
        body = response.json()
    except ValueError:
        return {"detail": response.text[:300]}
    return body if isinstance(body, dict) else {}


def _check_upload(response: httpx.Response) -> dict[str, Any]:
    body = _problem(response)
    status = response.status_code
    detail = body.get("detail") or body.get("code") or f"HTTP {status}"
    if status in (200, 202):
        return body
    if status == 403 and body.get("code") == "plan_limit_reached":
        # Quota de l'abonnement ou de la licence (nombre du mois, taille, stockage) : refusé.
        raise CliError(Exit.REJECTED, f"Rapport refusé : {detail}", error_code=body.get("code"))
    if status in (401, 403):
        raise CliError(Exit.DENIED, f"Accès refusé : {detail}", error_code=body.get("code"))
    if status in (409, 413) or (status == 422 and "ingestion_id" in body):
        raise CliError(
            Exit.REJECTED,
            f"Rapport rejeté : {detail}",
            error_code=body.get("code"),
            ingestion_id=body.get("ingestion_id"),
        )
    if status == 422:
        raise CliError(Exit.CONFIG, f"Paramètres invalides : {detail}", error_code=body.get("code"))
    raise CliError(Exit.FAILED, f"Réponse inattendue : {detail}", error_code=body.get("code"))


# Au-delà, la session live a expiré (24 h sans rapport final) : le fichier est périmé.
LIVE_SESSION_MAX_AGE_S = 24 * 3600


def _live_session(path: Path | None, out: Output | None = None) -> str | None:
    """Session live écrite par un adaptateur ; absente, illisible ou périmée : aucune (le
    rapport est déposé normalement, sans rattachement).

    Périmée = écrite il y a plus de 24 h, ou par une autre exécution que celle en cours
    (`TEST_ANALYTICS_RUN_ID` ou identifiant de la CI différent) : un fichier resté d'une
    exécution précédente ne rattache jamais le rapport à une ancienne session."""
    if path is None or not path.is_file():
        return None
    try:
        content = json.loads(path.read_text())
        session_id = content["live_session_id"]
        age = time.time() - path.stat().st_mtime
    except (ValueError, KeyError, OSError, TypeError):
        return None
    if age > LIVE_SESSION_MAX_AGE_S:
        reason = "écrit il y a plus de 24 h"
    elif (current := current_run_id()) and content.get("external_run_id") not in (None, current):
        reason = f"écrit par une autre exécution ({content.get('external_run_id')})"
    else:
        return session_id
    if out is not None:
        out.warn(f"Fichier de session live {path} ignoré : {reason}.")
    return None


def _wait(client: httpx.Client, out: Output, status_url: str, timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        response = _request(client, out, "GET", status_url)
        if response.status_code in (401, 403):
            raise CliError(Exit.DENIED, "Accès refusé au suivi de l'ingestion.")
        body = _problem(response)
        status = body.get("status")
        if status in FINAL_STATUSES:
            return body
        if time.monotonic() >= deadline:
            raise CliError(
                Exit.FAILED,
                f"Délai de {timeout:.0f} s dépassé (statut {status}).",
                ingestion_id=body.get("id"),
            )
        out.info(f"… {status}")
        time.sleep(POLL_INTERVAL)


def _client(url: str, api_key: str) -> httpx.Client:
    headers = {
        "Authorization": f"Bearer {api_key}",
        "User-Agent": f"test-analytics-cli/{__version__}",
    }
    return httpx.Client(base_url=url.rstrip("/"), headers=headers, timeout=60, transport=TRANSPORT)


def _finish(out: Output, error: CliError | None, payload: dict[str, Any], strict: bool) -> None:
    code = error.code if error else Exit.OK
    payload = {**payload, "exit_code": int(code)}
    if error:
        payload["error"] = {
            "message": error.message,
            **{k: v for k, v in error.details.items() if v},
        }
        if strict or code == Exit.GATE_FAILED:
            out.result(payload)
            typer.echo(f"Erreur : {error.message}", err=True)
            raise typer.Exit(int(code))
        out.warn(f"{error.message} (code {int(code)} toléré sans --strict)")
        payload["exit_code"] = 0
        payload["tolerated_exit_code"] = int(code)
    out.result(payload)
    raise typer.Exit(0)


def _merged_junit(directory: Path, since: float | None = None) -> Path:
    """Rapports JUnit d'un dossier (Maven Surefire/Failsafe, Gradle : un fichier par classe)
    réunis en un seul document `<testsuites>`, déposé comme un seul run. `since` (horodatage)
    écarte les fichiers d'une exécution précédente restés dans le dossier."""
    import tempfile
    import xml.etree.ElementTree as ET

    from defusedxml import DefusedXmlException
    from defusedxml import ElementTree as SafeET  # DTD et entités refusées, comme la plateforme

    files = sorted(
        p
        for p in directory.glob("*.xml")
        if p.is_file() and (since is None or p.stat().st_mtime >= since)
    )
    if not files:
        raise CliError(Exit.CONFIG, f"Aucun rapport .xml récent dans le dossier {directory}.")
    merged = ET.Element("testsuites")
    for path in files:
        try:
            root = SafeET.parse(path, forbid_dtd=True).getroot()
        except (ET.ParseError, DefusedXmlException) as error:
            raise CliError(Exit.CONFIG, f"XML invalide : {path} ({error})") from error
        merged.extend(list(root) if root.tag == "testsuites" else [root])
    handle, name = tempfile.mkstemp(prefix="test-analytics-", suffix=".xml")
    with open(handle, "wb") as stream:
        ET.ElementTree(merged).write(stream, encoding="utf-8", xml_declaration=True)
    return Path(name)


def send_report(
    out: Output,
    url: str | None,
    api_key: str | None,
    file: Path,
    format: str,
    fields: dict[str, Any],
    *,
    live_session_file: Path | None = None,
    wait: bool = False,
    timeout: float = 300.0,
    source: str = "CLI",
    since: float | None = None,
) -> dict[str, Any]:
    """Dépose un rapport et renvoie le résultat ; lève `CliError`. Utilisé par `upload`, `run`
    et l'envoi automatique des adaptateurs. URL et clé : options ou environnement, sinon
    `test-analytics login` ; branche et commit : sinon le dépôt git courant."""
    payload: dict[str, Any] = {"file": str(file)}
    if format not in FORMATS:
        raise CliError(Exit.CONFIG, f"--format doit valoir {', '.join(FORMATS)}.")
    url, api_key = settings.resolve(url, "url"), settings.resolve(api_key, "api_key")
    if not url or not api_key:
        raise CliError(
            Exit.CONFIG,
            "Configuration incomplète : lancez `test-analytics login`, ou définissez "
            "TEST_ANALYTICS_URL et TEST_ANALYTICS_API_KEY.",
        )
    merged = None
    if file.is_dir() and format in ("junit-xml", "auto"):
        merged = file = _merged_junit(file, since)
        format = "junit-xml"
    if not file.is_file():
        raise CliError(Exit.CONFIG, f"Fichier introuvable : {file}")
    fields = dict(fields)
    if not (fields.get("branch") and fields.get("commit_sha")):
        branch, commit = settings.git_context()
        fields["branch"] = fields.get("branch") or branch
        fields["commit_sha"] = fields.get("commit_sha") or commit
    fields["live_session_id"] = fields.get("live_session_id") or _live_session(
        live_session_file, out
    )
    data = {k: v for k, v in {**fields, "format": format, "source": source}.items() if v}
    out.debug(f"POST {url.rstrip('/')}/api/v1/ingestions (clé API masquée)")
    try:
        with _client(url, api_key) as client, file.open("rb") as stream:
            response = _request(
                client, out, "POST", "/api/v1/ingestions",
                data=data, files={"report_file": (file.name, stream, "application/octet-stream")},
            )  # fmt: skip
            accepted = _check_upload(response)
            payload.update(
                ingestion_id=accepted.get("ingestion_id"),
                status=accepted.get("status"),
                status_url=accepted.get("status_url"),
                replay=response.status_code == 200,
            )
            out.info(f"Rapport reçu : ingestion {payload['ingestion_id']} ({payload['status']}).")
            if wait:
                final = _wait(client, out, accepted["status_url"], timeout)
                payload.update(status=final["status"], test_run_id=final.get("test_run_id"))
                if final["status"] == "REJECTED":
                    error = final.get("error") or {}
                    raise CliError(
                        Exit.REJECTED,
                        f"Rapport rejeté : {error.get('message')}",
                        error_code=error.get("code"),
                    )
                if final["status"] == "FAILED":
                    raise CliError(Exit.FAILED, "Traitement en échec sur la plateforme.")
                out.info(f"Traitement terminé : run {final.get('test_run_id')}.")
    finally:
        if merged is not None:
            merged.unlink(missing_ok=True)
    return payload


@app.command()
def upload(
    format: Annotated[
        str,
        typer.Option(
            "--format",
            help="robot-xml, junit-xml, playwright-json, cucumber-json, allure-results (.zip), "
            "jmeter-jtl, k6-json, cobertura, jacoco, lcov ou auto",
        ),
    ],
    file: Annotated[
        Path,
        typer.Option(
            "--file",
            help="Rapport (.xml, ou .zip/.gz d'un fichier) ; un dossier de rapports JUnit "
            "(Maven, Gradle) est réuni en un seul run",
        ),
    ],
    url: Annotated[
        str | None, typer.Option(envvar="TEST_ANALYTICS_URL", help="URL de la plateforme")
    ] = None,
    api_key: Annotated[
        str | None,
        typer.Option(envvar="TEST_ANALYTICS_API_KEY", help="Clé API du projet", show_default=False),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(envvar="TEST_ANALYTICS_PROJECT", help="Identifiant du projet (contrôle)"),
    ] = None,
    branch: Annotated[str | None, typer.Option(help="Branche")] = None,
    commit: Annotated[str | None, typer.Option(help="SHA du commit")] = None,
    build_id: Annotated[
        str | None, typer.Option("--build-id", help="Identifiant du build CI")
    ] = None,
    environment: Annotated[str | None, typer.Option(help="Environnement (staging, prod…)")] = None,
    browser: Annotated[str | None, typer.Option(help="Navigateur (chromium, firefox…)")] = None,
    os: Annotated[str | None, typer.Option("--os", help="Système (linux, android 14…)")] = None,
    device: Annotated[str | None, typer.Option(help="Appareil (pixel 8…)")] = None,
    app_version: Annotated[
        str | None, typer.Option("--app-version", help="Version de l'application testée")
    ] = None,
    dataset_version: Annotated[
        str | None, typer.Option("--dataset-version", help="Version du jeu de données")
    ] = None,
    external_run_id: Annotated[
        str | None, typer.Option("--external-run-id", help="Clé d'idempotence")
    ] = None,
    framework: Annotated[str | None, typer.Option(help="Indice : pytest, robot, testng…")] = None,
    metadata: Annotated[str | None, typer.Option(help="Objet JSON (16 Ko au plus)")] = None,
    live_session_id: Annotated[
        str | None,
        typer.Option(
            "--live-session-id",
            envvar="TEST_ANALYTICS_LIVE_SESSION_ID",
            help="Session live finalisée par ce rapport",
        ),
    ] = None,
    live_session_file: Annotated[
        Path | None,
        typer.Option(
            "--live-session-file",
            help="Fichier écrit par l'adaptateur live (.test-analytics-live.json) ; ignoré s'il "
            "n'existe pas",
        ),
    ] = None,
    wait: Annotated[bool, typer.Option("--wait", help="Attendre la fin du traitement")] = False,
    timeout: Annotated[float, typer.Option(help="Délai maximal d'attente, en secondes")] = 300.0,
    strict: Annotated[
        bool, typer.Option("--strict", help="Code retour non nul en cas d'échec")
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Sortie JSON pour les scripts")] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="Détails HTTP (sans la clé)")] = False,
) -> None:
    """Dépose un rapport. Codes : 0 succès (ou échec toléré), 2 configuration invalide,
    3 accès refusé, 4 rapport rejeté, 5 traitement en échec ou délai dépassé,
    6 plateforme injoignable."""
    out = Output(as_json, verbose)
    fields = {
        "branch": branch,
        "commit_sha": commit,
        "build_id": build_id,
        "environment": environment,
        "browser": browser,
        "os": os,
        "device": device,
        "app_version": app_version,
        "dataset_version": dataset_version,
        "external_run_id": external_run_id,
        "framework": framework,
        "metadata": metadata,
        "live_session_id": live_session_id,
        "project_id": project,
    }
    payload: dict[str, Any] = {"file": str(file)}
    try:
        payload = send_report(
            out, url, api_key, file, format, fields,
            live_session_file=live_session_file, wait=wait, timeout=timeout,
        )  # fmt: skip
    except CliError as error:
        _finish(out, error, payload, strict)
    _finish(out, None, payload, strict)


def _check_gate(response: httpx.Response) -> dict[str, Any]:
    body = _problem(response)
    status = response.status_code
    detail = body.get("detail") or body.get("code") or f"HTTP {status}"
    if status == 200:
        return body
    if status in (401, 403):
        raise CliError(Exit.DENIED, f"Accès refusé : {detail}", error_code=body.get("code"))
    if status in (404, 422):
        raise CliError(
            Exit.CONFIG, f"Évaluation impossible : {detail}", error_code=body.get("code")
        )
    raise CliError(Exit.FAILED, f"Réponse inattendue : {detail}", error_code=body.get("code"))


def _project_of_key(client: httpx.Client, out: Output) -> str:
    response = _request(client, out, "GET", "/api/v1/api-keys/current")
    if response.status_code != 200:
        _check_gate(response)
    return _problem(response)["project_id"]


def _not_promoted(result: dict[str, Any]) -> bool:
    """Build pas encore validé dans l'environnement précédent : attendre ne changera rien."""
    return (result.get("promotion") or {}).get("status") == "NOT_VALIDATED"


@app.command()
def gate(
    build_id: Annotated[str, typer.Option("--build-id", help="Build CI à évaluer")],
    base_build_id: Annotated[
        str | None,
        typer.Option("--base-build-id", help="Référence des nouveaux échecs (défaut : précédent)"),
    ] = None,
    env: Annotated[
        str | None,
        typer.Option(
            "--env", help="Environnement évalué ; chaîne de promotion du projet appliquée"
        ),
    ] = None,
    url: Annotated[
        str | None, typer.Option(envvar="TEST_ANALYTICS_URL", help="URL de la plateforme")
    ] = None,
    api_key: Annotated[
        str | None,
        typer.Option(
            envvar="TEST_ANALYTICS_API_KEY",
            help="Clé API du projet (scope quality-gate:read)",
            show_default=False,
        ),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(envvar="TEST_ANALYTICS_PROJECT", help="Projet (défaut : celui de la clé)"),
    ] = None,
    wait: Annotated[
        bool, typer.Option("--wait/--no-wait", help="Attendre la fin des ingestions du build")
    ] = True,
    timeout: Annotated[float, typer.Option(help="Délai maximal d'attente, en secondes")] = 300.0,
    strict: Annotated[
        bool, typer.Option("--strict", help="Code non nul aussi en cas d'erreur technique")
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Sortie JSON pour les scripts")] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="Détails HTTP (sans la clé)")] = False,
) -> None:
    """Évalue le quality gate d'un build. Codes : 0 PASS (ou erreur tolérée), 10 FAIL ou
    promotion refusée (build non validé dans l'environnement précédent), 2 configuration
    invalide, build ou environnement inconnu, 3 accès refusé, 5 délai dépassé,
    6 plateforme injoignable."""
    out = Output(as_json, verbose)
    payload: dict[str, Any] = {"build_id": build_id}
    try:
        url, api_key = settings.resolve(url, "url"), settings.resolve(api_key, "api_key")
        if not url or not api_key:
            raise CliError(
                Exit.CONFIG,
                "Configuration incomplète : lancez `test-analytics login`, ou définissez "
                "TEST_ANALYTICS_URL et TEST_ANALYTICS_API_KEY.",
            )
        with _client(url, api_key) as client:
            project_id = project or _project_of_key(client, out)
            params = {"build_id": build_id}
            if base_build_id:
                params["base_build_id"] = base_build_id
            if env:
                params["environment"] = env
            path = f"/api/v1/projects/{project_id}/quality-gate/evaluate"
            deadline = time.monotonic() + timeout
            while True:
                result = _check_gate(_request(client, out, "GET", path, params=params))
                if result["status"] != "PENDING" or not wait or _not_promoted(result):
                    break
                if time.monotonic() >= deadline:
                    raise CliError(
                        Exit.FAILED, f"Délai de {timeout:.0f} s dépassé : ingestions en cours."
                    )
                out.info("… ingestions du build en cours")
                time.sleep(POLL_INTERVAL)
        payload["evaluation"] = result
        verdict = result["status"]
        out.info(f"Quality gate du build {build_id} : {verdict}")
        for reason in result.get("reasons", []):
            out.info(f"  - {reason}")
        if verdict == "FAIL":
            raise CliError(Exit.GATE_FAILED, "Quality gate négatif.", reasons=result["reasons"])
        if _not_promoted(result):
            raise CliError(Exit.GATE_FAILED, "Promotion refusée.", reasons=result["reasons"])
        if verdict == "PENDING":
            raise CliError(Exit.FAILED, "Ingestions du build encore en cours (--no-wait).")
    except CliError as error:
        _finish(out, error, payload, strict)
    _finish(out, None, payload, strict)


@app.command()
def deploy(
    environment: Annotated[
        str, typer.Option("--environment", help="Environnement déployé (preproduction…)")
    ],
    version: Annotated[str, typer.Option("--version", help="Version déployée")],
    commit: Annotated[str | None, typer.Option(help="SHA du commit déployé")] = None,
    deployed_at: Annotated[
        str | None,
        typer.Option("--deployed-at", help="Date ISO 8601 avec fuseau (défaut : maintenant)"),
    ] = None,
    pipeline_url: Annotated[
        str | None, typer.Option("--pipeline-url", help="URL de la pipeline de déploiement")
    ] = None,
    url: Annotated[
        str | None, typer.Option(envvar="TEST_ANALYTICS_URL", help="URL de la plateforme")
    ] = None,
    api_key: Annotated[
        str | None,
        typer.Option(
            envvar="TEST_ANALYTICS_API_KEY",
            help="Clé API du projet (scope deployment:write)",
            show_default=False,
        ),
    ] = None,
    strict: Annotated[
        bool, typer.Option("--strict", help="Code retour non nul en cas d'échec")
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Sortie JSON pour les scripts")] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="Détails HTTP (sans la clé)")] = False,
) -> None:
    """Déclare un déploiement, affiché sur les courbes du projet. Codes : 0 succès (ou échec
    toléré), 2 configuration ou paramètres invalides, 3 accès refusé, 6 plateforme
    injoignable. Un renvoi identique ne crée pas de doublon."""
    out = Output(as_json, verbose)
    payload: dict[str, Any] = {"environment": environment, "version": version}
    try:
        url, api_key = settings.resolve(url, "url"), settings.resolve(api_key, "api_key")
        if not url or not api_key:
            raise CliError(
                Exit.CONFIG,
                "Configuration incomplète : lancez `test-analytics login`, ou définissez "
                "TEST_ANALYTICS_URL et TEST_ANALYTICS_API_KEY.",
            )
        body = {
            "environment": environment,
            "version": version,
            "commit_sha": commit,
            "deployed_at": deployed_at,
            "pipeline_url": pipeline_url,
        }
        with _client(url, api_key) as client:
            response = _request(
                client,
                out,
                "POST",
                "/api/v1/deployments",
                json={k: v for k, v in body.items() if v},
            )
        problem = _problem(response)
        detail = problem.get("detail") or problem.get("code") or f"HTTP {response.status_code}"
        if response.status_code in (401, 403):
            raise CliError(Exit.DENIED, f"Accès refusé : {detail}", error_code=problem.get("code"))
        if response.status_code == 422:
            raise CliError(
                Exit.CONFIG, f"Paramètres invalides : {detail}", error_code=problem.get("code")
            )
        if response.status_code not in (200, 201):
            raise CliError(Exit.FAILED, f"Réponse inattendue : {detail}")
        payload["deployment_id"] = problem["id"]
        payload["created"] = response.status_code == 201
        state = "enregistré" if response.status_code == 201 else "déjà enregistré"
        out.info(f"Déploiement {version} en {environment} {state} ({problem['id']})")
    except CliError as error:
        _finish(out, error, payload, strict)
    _finish(out, None, payload, strict)


@app.command("live-perf")
def live_perf(
    format: Annotated[str, typer.Option("--format", help="jmeter-jtl ou k6-json")],
    file: Annotated[Path, typer.Option("--file", help="Fichier de résultats en cours d'écriture")],
    idle_timeout: Annotated[
        float, typer.Option("--idle-timeout", help="Fin quand le fichier ne grandit plus (s)")
    ] = 30.0,
) -> None:
    """Suit en direct une campagne lancée ailleurs (autre étape de CI, conteneur JMeter) ou
    reprend une collecte interrompue (`TEST_ANALYTICS_LIVE_RESUME=1` : même session, fenêtres
    déjà reçues ignorées). S'arrête quand le fichier ne grandit plus pendant `--idle-timeout`
    secondes ; le rapport final se dépose ensuite avec `upload --live-session-file`."""
    if format not in performance_live.TOOLS:
        typer.echo("Erreur : --format doit valoir jmeter-jtl ou k6-json.", err=True)
        raise typer.Exit(int(Exit.CONFIG))
    if os.environ.get("TEST_ANALYTICS_LIVE", "").lower() not in ("1", "true", "yes"):
        os.environ["TEST_ANALYTICS_LIVE"] = "1"
    collector = performance_live.collector_from_env(file, format)
    if collector is None:
        typer.echo("Live de performance indisponible : le rapport final suffit.", err=True)
        raise typer.Exit(0)
    try:
        while time.monotonic() - collector.last_growth < idle_timeout:
            collector.step()
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        collector.finish()
    typer.echo(
        f"Live de performance : {collector.aggregator.samples} requêtes, "
        f"{collector.sent_windows} fenêtres envoyées."
    )


@app.command("live-run-id")
def live_run_id() -> None:
    """Affiche un identifiant d'exécution locale pour le mode live, à partager entre plusieurs
    processus (Pabot…) : `export TEST_ANALYTICS_RUN_ID=$(test-analytics live-run-id)`."""
    from test_analytics_cli.live.client import local_run_id

    typer.echo(local_run_id())


@app.command()
def login(
    url: Annotated[
        str | None, typer.Option(envvar="TEST_ANALYTICS_URL", help="URL de la plateforme")
    ] = None,
    api_key: Annotated[
        str | None,
        typer.Option(envvar="TEST_ANALYTICS_API_KEY", help="Clé API du projet", show_default=False),
    ] = None,
) -> None:
    """Enregistre l'URL et la clé API du projet sur ce poste (fichier lisible de vous seul),
    pour envoyer des rapports sans CI ni variables d'environnement. La clé est vérifiée."""
    url = (url or typer.prompt("URL de la plateforme")).rstrip("/")
    api_key = api_key or typer.prompt("Clé API du projet (ta_…)", hide_input=True)
    out = Output(False, False)
    try:
        with _client(url, api_key) as client:
            response = _request(client, out, "GET", "/api/v1/api-keys/current")
    except CliError as error:
        typer.echo(f"Erreur : {error.message}", err=True)
        raise typer.Exit(int(error.code)) from error
    if response.status_code != 200:
        typer.echo("Erreur : clé API refusée par la plateforme.", err=True)
        raise typer.Exit(int(Exit.DENIED))
    key = response.json()
    path = settings.save({"url": url, "api_key": api_key, "project_id": key.get("project_id")})
    scopes = ", ".join(key.get("scopes") or [])
    typer.echo(f"Configuration enregistrée dans {path} (projet {key.get('project_id')}, {scopes}).")


@app.command()
def logout() -> None:
    """Supprime la configuration enregistrée par `login` sur ce poste."""
    removed = settings.forget()
    typer.echo("Configuration supprimée." if removed else "Aucune configuration enregistrée.")


@app.command(context_settings={"allow_extra_args": True, "ignore_unknown_options": True})
def run(
    ctx: typer.Context,
    format: Annotated[str, typer.Option("--format", help="Format du rapport produit")],
    file: Annotated[
        Path, typer.Option("--file", help="Rapport produit par la commande (fichier ou dossier)")
    ],
    environment: Annotated[str | None, typer.Option(help="Environnement (staging…)")] = None,
    framework: Annotated[str | None, typer.Option(help="Indice : pytest, cypress…")] = None,
    build_id: Annotated[str | None, typer.Option("--build-id", help="Build")] = None,
    live_session_file: Annotated[
        Path, typer.Option("--live-session-file", help="Fichier de session live éventuel")
    ] = Path(".test-analytics-live.json"),
    wait: Annotated[bool, typer.Option("--wait", help="Attendre la fin du traitement")] = False,
    strict: Annotated[
        bool, typer.Option("--strict", help="Échec d'envoi : code non nul si les tests passent")
    ] = False,
    verbose: Annotated[bool, typer.Option("--verbose", help="Détails HTTP (sans la clé)")] = False,
) -> None:
    """Lance les tests puis envoie leur rapport, même s'ils échouent :
    `test-analytics run --format junit-xml --file target/surefire-reports -- mvn test`.
    Rend le code de sortie des tests ; un échec d'envoi ne le change pas (sauf --strict quand
    les tests ont réussi)."""
    import subprocess

    from test_analytics_cli.live.client import local_run_id

    command = list(ctx.args)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        typer.echo("Erreur : indiquez la commande de tests après --.", err=True)
        raise typer.Exit(int(Exit.CONFIG))
    # Sans CI : un identifiant partagé avec les adaptateurs lancés par la commande (JVM forkée
    # par Maven comprise), pour que leur fichier de session soit reconnu au dépôt.
    if not current_run_id():
        os.environ["TEST_ANALYTICS_RUN_ID"] = local_run_id()
    started = time.time() - 1
    # Campagne JMeter/k6 avec TEST_ANALYTICS_LIVE=1 : mesures suivies pendant l'exécution.
    collector = performance_live.collector_from_env(file, format)
    if collector is not None:
        collector.start()
    try:
        # Commande choisie par l'utilisateur sur son propre poste, comme dans son terminal.
        tests = subprocess.run(command, check=False).returncode  # noqa: S603
    except OSError as error:
        typer.echo(f"Erreur : commande introuvable ({error}).", err=True)
        raise typer.Exit(127) from error
    finally:
        if collector is not None:
            collector.finish()
    out = Output(False, verbose)
    fields = {"environment": environment, "framework": framework, "build_id": build_id}
    try:
        send_report(
            out, None, None, file, format, fields,
            live_session_file=live_session_file, wait=wait, since=started,
        )  # fmt: skip
    except CliError as error:
        out.warn(f"rapport non envoyé : {error.message}")
        if strict and tests == 0:
            raise typer.Exit(int(error.code)) from error
    raise typer.Exit(tests)
