"""Live de performance : collecte pendant une campagne JMeter ou k6.

Le collecteur suit le fichier de résultats pendant qu'il s'écrit (JTL CSV de JMeter, sortie
`--out json` de k6), en ne lisant que des enregistrements complets : une ligne sans fin de
ligne, ou un champ CSV entre guillemets qui se poursuit, attend la lecture suivante. Les
requêtes sont agrégées par transaction sur des fenêtres de 10 s (heure de fin de la requête) ;
une fenêtre part quand le fichier a dépassé sa fin de `grace_s` secondes, une requête arrivée
plus tard est comptée dans `late` et ne vient que du rapport final. La mémoire ne dépend que
du nombre de transactions et de fenêtres ouvertes, jamais de la durée de la campagne.

Règles des agrégats définitifs de la plateforme : JMeter, transaction = `label`, erreur =
`success` différent de `true`, parents de contrôleurs de transaction (« Number of samples in
transaction ») hors total ; k6, une requête par point `http_req_duration`, transaction = tag
`name` (sinon l'URL), erreur = `expected_response` différent de `true`, utilisateurs = dernier
point `vus`. Le JTL XML ne se lit pas de façon incrémentale fiable : rapport final uniquement.
"""

from __future__ import annotations

import codecs
import csv
import json
import logging
import math
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from test_analytics_cli.live.client import LiveClient

logger = logging.getLogger("test_analytics_cli.live")

WINDOW_S = 10
BUCKET_BASE = 1.05
MAX_BUCKET = 400
MAX_LABELS = 500
TRANSACTION_MESSAGE = "Number of samples in transaction"
TOOLS = {"jmeter-jtl": "JMETER", "k6-json": "K6"}


def bucket(ms: float) -> int:
    """Classe d'histogramme, identique à la plateforme : 0 sous 1 ms, puis
    [1,05^(b-1) ; 1,05^b[ ms."""
    if ms < 1:
        return 0
    return min(MAX_BUCKET, 1 + math.floor(math.log(ms) / math.log(BUCKET_BASE)))


@dataclass
class _Window:
    controller: bool
    samples: int = 0
    errors: int = 0
    sum_ms: int = 0
    min_ms: int = 0
    max_ms: int = 0
    received_bytes: int | None = None
    max_threads: int | None = None
    histogram: dict[int, int] = field(default_factory=dict)


class Aggregator:
    """Fenêtres ouvertes par (début, transaction) ; `closed(...)` rend celles à envoyer."""

    def __init__(self, window_s: int = WINDOW_S, grace_s: float = 10.0) -> None:
        self.window_s = window_s
        self.grace_ms = grace_s * 1000
        self.watermark = 0
        self.samples = 0
        self.late = 0
        self.ignored_labels = 0
        self._open: dict[tuple[int, str], _Window] = {}
        self._sent_before = 0  # fenêtres commençant avant (s) : déjà envoyées
        self._labels: set[str] = set()

    def add(
        self,
        end_ms: int,
        label: str,
        elapsed: int,
        success: bool,
        received: int | None = None,
        threads: int | None = None,
        controller: bool = False,
    ) -> None:
        start = (end_ms // 1000) // self.window_s * self.window_s
        if start < self._sent_before:
            self.late += 1
            return
        if label not in self._labels:
            if len(self._labels) >= MAX_LABELS:
                self.ignored_labels += 1
                return
            self._labels.add(label)
        label = label[:500] or "(sans nom)"
        window = self._open.get((start, label))
        if window is None:
            window = self._open[(start, label)] = _Window(controller, min_ms=elapsed)
        window.samples += 1
        window.errors += 0 if success else 1
        window.sum_ms += elapsed
        window.min_ms = min(window.min_ms, elapsed)
        window.max_ms = max(window.max_ms, elapsed)
        if received is not None:
            window.received_bytes = (window.received_bytes or 0) + received
        if threads is not None:
            window.max_threads = max(window.max_threads or 0, threads)
        index = bucket(elapsed)
        window.histogram[index] = window.histogram.get(index, 0) + 1
        self.samples += 1
        self.watermark = max(self.watermark, end_ms)

    def closed(self, everything: bool = False) -> list[dict[str, Any]]:
        """Fenêtres terminées (toutes à la fin de la campagne), au format du contrat. Une
        fenêtre est terminée quand le fichier a dépassé sa fin de `grace_s` ; ensuite, toute
        requête qui lui revient est en retard."""
        if everything:
            ready = sorted(self._open)
            if ready:
                self._sent_before = max(self._sent_before, ready[-1][0] + self.window_s)
        else:
            limit_s = (self.watermark - self.grace_ms) / 1000
            last_closed = math.floor((limit_s - self.window_s) / self.window_s) * self.window_s
            ready = sorted(key for key in self._open if key[0] <= last_closed)
            self._sent_before = max(self._sent_before, last_closed + self.window_s)
        return [
            _as_contract(start, label, self._open.pop((start, label))) for start, label in ready
        ]


def _as_contract(start: int, label: str, window: _Window) -> dict[str, Any]:
    out: dict[str, Any] = {
        "start": datetime.fromtimestamp(start, tz=timezone.utc).isoformat(),
        "label": label,
        "samples": window.samples,
        "errors": window.errors,
        "sum_ms": window.sum_ms,
        "min_ms": window.min_ms,
        "max_ms": window.max_ms,
        "histogram": {str(k): v for k, v in sorted(window.histogram.items())},
    }
    if window.controller:
        out["transaction_controller"] = True
    if window.received_bytes is not None:
        out["received_bytes"] = window.received_bytes
    if window.max_threads is not None:
        out["max_threads"] = window.max_threads
    return out


class _Lines:
    """Découpe un flux d'octets en lignes complètes (UTF-8 décodé au fil de l'eau)."""

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._pending = ""

    def feed(self, data: bytes, final: bool = False) -> list[str]:
        self._pending += self._decoder.decode(data, final)
        *lines, self._pending = self._pending.split("\n")
        if final and self._pending:
            lines.append(self._pending)
            self._pending = ""
        return [line.rstrip("\r") for line in lines]


class JtlCsvReader:
    """JTL CSV avec en-tête ; un champ entre guillemets peut contenir des fins de ligne."""

    def __init__(self, aggregator: Aggregator) -> None:
        self.aggregator = aggregator
        self.columns: dict[str, int] | None = None
        self.unsupported: str | None = None
        self.invalid = 0
        self._lines = _Lines()
        self._record = ""

    def feed(self, data: bytes, final: bool = False) -> None:
        for line in self._lines.feed(data, final):
            if self.unsupported:
                return
            self._record = f"{self._record}\n{line}" if self._record else line
            if self._record.count('"') % 2:
                continue  # champ entre guillemets non terminé : attendre la suite
            record, self._record = self._record, ""
            if record.strip():
                self._row(next(csv.reader([record]), []))

    def _row(self, row: list[str]) -> None:
        if self.columns is None:
            header = [c.strip().lstrip("﻿") for c in row]
            if header and header[0].startswith("<"):
                self.unsupported = "JTL XML : rapport final uniquement"
                return
            if not {"timeStamp", "elapsed", "label", "success"} <= set(header):
                self.unsupported = "JTL sans en-tête CSV attendu (timeStamp, elapsed, label…)"
                return
            self.columns = {name: i for i, name in enumerate(header)}
            return
        get = self._get(row)
        try:
            start, elapsed = int(get("timeStamp")), int(get("elapsed"))
        except (TypeError, ValueError):
            self.invalid += 1
            return
        received = get("bytes")
        threads = get("allThreads")
        self.aggregator.add(
            start + elapsed,
            get("label") or "",
            elapsed,
            (get("success") or "").lower() == "true",
            int(received) if received and received.isdigit() else None,
            int(threads) if threads and threads.isdigit() else None,
            (get("responseMessage") or "").startswith(TRANSACTION_MESSAGE),
        )

    def _get(self, row: list[str]):
        columns = self.columns or {}

        def get(name: str) -> str | None:
            index = columns.get(name)
            return row[index] if index is not None and index < len(row) else None

        return get


_FRACTION = re.compile(r"\.(\d+)")


def _k6_time(text: str) -> datetime:
    """Horodatage k6 (fraction jusqu'à la nanoseconde) : Python 3.10 n'accepte que 3 ou 6
    chiffres, ramenés ici à 6."""
    text = _FRACTION.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), text, count=1)
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


class K6JsonReader:
    """Sortie `k6 run --out json` : une ligne JSON par point."""

    def __init__(self, aggregator: Aggregator) -> None:
        self.aggregator = aggregator
        self.unsupported: str | None = None
        self.invalid = 0
        self._lines = _Lines()
        self._vus: int | None = None

    def feed(self, data: bytes, final: bool = False) -> None:
        for line in self._lines.feed(data, final):
            if '"http_req_duration"' not in line and '"vus"' not in line:
                continue
            try:
                entry = json.loads(line)
            except ValueError:
                self.invalid += 1
                continue
            if entry.get("type") != "Point":
                continue
            point = entry.get("data") or {}
            if entry.get("metric") == "vus":
                self._vus = int(point.get("value") or 0)
                continue
            if entry.get("metric") != "http_req_duration":
                continue
            tags = point.get("tags") or {}
            try:
                elapsed = round(float(point["value"]))
                end = round(_k6_time(point["time"]).timestamp() * 1000)
            except (KeyError, TypeError, ValueError):
                self.invalid += 1
                continue
            self.aggregator.add(
                end,
                tags.get("name") or tags.get("url") or "(sans nom)",
                elapsed,
                tags.get("expected_response", "true") == "true",
                None,
                self._vus,
            )


class PerformanceLiveClient(LiveClient):
    """Client d'une campagne live : mêmes garanties que le client des tests (tampon borné,
    fil d'arrière-plan, essais, désactivation avec avertissement), lots de fenêtres."""

    OPEN_PATH = "/api/v1/projects/{project_id}/live-performance-sessions"
    BATCH_PATH = "/api/v1/live-sessions/{session_id}/metrics"
    BATCH_KEY = "windows"
    BATCH_LIMIT = "max_batch_windows"

    def __init__(self, url: str, api_key: str, external_run_id: str, *, tool: str, **kw) -> None:
        kw.pop("framework", None)
        super().__init__(url, api_key, external_run_id, **kw)
        self._open_body["tool"] = tool

    def add_windows(self, windows: list[dict[str, Any]]) -> None:
        if not self.enabled or not windows:
            return
        with self._lock:
            for window in windows:
                if len(self._buffer) >= self._max_buffer:
                    self._buffer.popleft()
                    self.dropped += 1
                self._buffer.append(window)
        self._wake.set()

    def finish(self, expected_total: int | None = None) -> None:
        """Vide le tampon (borné dans le temps) et arrête le fil ; pas de RUN_FINISHED."""
        if self.session_id is not None and self.enabled:
            self.flush(self._finish_timeout)
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self._http.close()


class Collector:
    """Suit un fichier de résultats et envoie les fenêtres terminées ; `finish()` lit la fin
    du fichier et envoie toutes les fenêtres restantes."""

    def __init__(
        self,
        path: Path,
        result_format: str,
        client: PerformanceLiveClient | None,
        *,
        poll_s: float = 1.0,
        grace_s: float = 10.0,
        chunk: int = 1 << 20,
    ) -> None:
        self.path = path
        self.client = client
        self.aggregator = Aggregator(grace_s=grace_s)
        reader = JtlCsvReader if result_format == "jmeter-jtl" else K6JsonReader
        self.reader = reader(self.aggregator)
        self.sent_windows = 0
        self._poll_s = poll_s
        self._chunk = chunk
        self._offset = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_growth = time.monotonic()

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="test-analytics-perf", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self._poll_s):
            try:
                self.step()
            except Exception:  # le live ne fait jamais échouer la campagne
                logger.debug("collecte live en échec", exc_info=True)

    def step(self, final: bool = False) -> int:
        """Lit ce qui a été ajouté au fichier ; renvoie le nombre d'octets lus."""
        read = 0
        if self.path.is_file():
            with self.path.open("rb") as stream:
                stream.seek(self._offset)
                while data := stream.read(self._chunk):
                    self._offset += len(data)
                    read += len(data)
                    self.reader.feed(data)
                    if not final:
                        break
            if final:
                self.reader.feed(b"", final=True)
        if read:
            self.last_growth = time.monotonic()
        self._send(self.aggregator.closed(everything=final))
        return read

    def _send(self, windows: list[dict[str, Any]]) -> None:
        if windows and self.client is not None and not self.reader.unsupported:
            self.client.add_windows(windows)
            self.sent_windows += len(windows)

    def finish(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        try:
            self.step(final=True)
        finally:
            if self.client is not None:
                self.client.finish()
        if self.reader.unsupported:
            logger.warning("Live de performance ignoré : %s.", self.reader.unsupported)
        if self.aggregator.late:
            logger.info(
                "Live de performance : %s requêtes écrites trop tard pour leur fenêtre, comptées "
                "par le seul rapport final.",
                self.aggregator.late,
            )


def collector_from_env(path: Path, result_format: str) -> Collector | None:
    """Collecteur de la campagne si `TEST_ANALYTICS_LIVE=1` et le format est suivi ; None
    sinon. La session est ouverte ici : sans live disponible, rien n'est collecté."""
    from test_analytics_cli.live.client import from_env

    tool = TOOLS.get(result_format)
    if tool is None:
        return None
    client = from_env(None, client_class=PerformanceLiveClient, tool=tool)
    if client is None or not client.start():
        return None
    return Collector(path, result_format, client)  # type: ignore[arg-type]
