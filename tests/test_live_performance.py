"""Collecteur du live de performance : lecture incrémentale, fenêtres, envoi."""

import gzip
import json
import tracemalloc

import httpx
import pytest

from test_analytics_cli.live import client as live_client
from test_analytics_cli.live.performance import (
    Aggregator,
    Collector,
    JtlCsvReader,
    K6JsonReader,
    PerformanceLiveClient,
    bucket,
)

START = 1_793_000_000_000
HEADER = "timeStamp,elapsed,label,responseCode,responseMessage,success,bytes,allThreads\n"


def _feed_by_bytes(reader, data: bytes) -> None:
    for i in range(len(data)):
        reader.feed(data[i : i + 1])
    reader.feed(b"", final=True)


def test_records_are_read_only_when_complete_even_byte_by_byte():
    aggregator = Aggregator()
    reader = JtlCsvReader(aggregator)
    content = (
        HEADER
        + f"{START},120,Recherche,200,OK,true,900,4\n"
        + f'{START + 5},300,Paiement,503,"Erreur, serveur\nindisponible",false,10,4\n'
        + f"{START + 9},80,Parcours,200,Number of samples in transaction : 2,true,0,4"
    ).encode()  # dernière ligne sans fin de ligne : lue à la fin seulement

    _feed_by_bytes(reader, content)
    windows = {w["label"]: w for w in aggregator.closed(everything=True)}

    assert reader.invalid == 0 and aggregator.samples == 3
    assert windows["Paiement"]["errors"] == 1 and windows["Recherche"]["received_bytes"] == 900
    assert windows["Parcours"]["transaction_controller"] is True
    assert windows["Recherche"]["histogram"] == {str(bucket(120)): 1}
    assert windows["Recherche"]["start"] == "2026-10-26T07:33:20+00:00"


def test_an_xml_jtl_is_left_to_the_final_report():
    reader = JtlCsvReader(Aggregator())
    reader.feed(b'<?xml version="1.0"?>\n<testResults version="1.2">\n')

    assert reader.unsupported == "JTL XML : rapport final uniquement"


def test_k6_points_follow_the_platform_rules():
    aggregator = Aggregator()
    reader = K6JsonReader(aggregator)
    lines = [
        '{"type":"Metric","metric":"http_req_duration","data":{"type":"trend"}}',
        '{"type":"Point","metric":"vus","data":{"time":"2026-11-01T10:00:00Z","value":7,"tags":{}}}',
        '{"type":"Point","metric":"http_req_duration","data":{"time":"2026-11-01T10:00:01.5Z",'
        '"value":42.6,"tags":{"name":"api","expected_response":"false"}}}',
        '{"type":"Point","metric":"http_req_duration","data":{"time":"2026-11-01T10:00:02Z",'
        '"value":10,"tags":{"url":"https://x/y"}}}',
    ]
    _feed_by_bytes(reader, "\n".join(lines).encode())

    windows = {w["label"]: w for w in aggregator.closed(everything=True)}
    assert windows["api"] == {
        "start": "2026-11-01T10:00:00+00:00", "label": "api", "samples": 1, "errors": 1,
        "sum_ms": 43, "min_ms": 43, "max_ms": 43, "histogram": {str(bucket(43)): 1},
        "max_threads": 7,
    }  # fmt: skip
    assert windows["https://x/y"]["errors"] == 0


def test_a_window_leaves_after_the_grace_period_and_late_requests_are_counted():
    aggregator = Aggregator(grace_s=5)
    aggregator.add(START + 1_000, "a", 10, True)
    assert aggregator.closed() == []  # fenêtre [0 ; 10[ encore ouverte
    aggregator.add(START + 16_000, "a", 10, True)  # fichier à 16 s : 10 + 5 < 16
    first = aggregator.closed()
    aggregator.add(START + 2_000, "a", 10, True)  # requête de la première fenêtre, trop tard

    assert [w["samples"] for w in first] == [1]
    assert aggregator.late == 1
    assert [w["samples"] for w in aggregator.closed(everything=True)] == [1]


def test_memory_depends_on_open_windows_not_on_the_campaign_length():
    aggregator = Aggregator(grace_s=10)
    reader = JtlCsvReader(aggregator)
    reader.feed(HEADER.encode())
    tracemalloc.start()
    peak_small = peak_large = 0
    for n, peak_name in ((20_000, "small"), (200_000, "large")):
        tracemalloc.reset_peak()
        for i in range(n):
            reader.feed(f"{START + i * 5},{i % 900 + 1},T{i % 20},200,OK,true,1,1\n".encode())
            if i % 1000 == 0:
                aggregator.closed()
        peak = tracemalloc.get_traced_memory()[1]
        if peak_name == "small":
            peak_small = peak
        else:
            peak_large = peak
    tracemalloc.stop()

    # Dix fois plus de requêtes, presque autant de mémoire : seules les fenêtres ouvertes
    # (20 transactions, quelques fenêtres chacune) sont gardées.
    assert peak_large < 2 * peak_small + 200_000


def _platform(calls):
    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if request.url.path.endswith("/live-performance-sessions"):
            return httpx.Response(
                201, json={"id": "s-1", "max_batch_windows": 200, "heartbeat_interval_s": 30}
            )
        return httpx.Response(202, json={"accepted": 1, "duplicates": 0, "rejected": []})

    return httpx.MockTransport(handle)


def test_the_collector_follows_a_growing_file_and_sends_every_window(tmp_path):
    calls: list[httpx.Request] = []
    client = PerformanceLiveClient(
        "https://ta.example", "ta_AbCdEfGh_secret", "777", tool="JMETER",
        project_id="p-1", session_file=str(tmp_path / "live.json"),
        transport=_platform(calls), flush_interval=0.01, sleep=lambda _s: None,
    )  # fmt: skip
    assert client.start()
    results = tmp_path / "results.jtl"
    collector = Collector(results, "jmeter-jtl", client, grace_s=0)

    collector.step()  # fichier pas encore créé : rien
    with results.open("w") as stream:
        stream.write(HEADER + f"{START},50,A,200,OK,true,1,1\n{START + 30_000},")
        stream.flush()
        collector.step()  # ligne incomplète : attend
        stream.write("60,A,200,OK,true,1,1\n")
    collector.finish()

    opened = json.loads(calls[0].content)
    batches = [json.loads(gzip.decompress(c.content)) for c in calls[1:]]
    sent = [w for b in batches for w in b["windows"]]
    assert opened == {"external_run_id": "777", "tool": "JMETER"}
    assert {c.url.path for c in calls[1:]} == {"/api/v1/live-sessions/s-1/metrics"}
    assert sorted(w["sum_ms"] for w in sent) == [50, 60]
    assert json.loads((tmp_path / "live.json").read_text())["live_session_id"] == "s-1"


def test_without_live_run_does_not_collect(monkeypatch, tmp_path):
    from test_analytics_cli.live import performance

    monkeypatch.delenv("TEST_ANALYTICS_LIVE", raising=False)

    assert performance.collector_from_env(tmp_path / "r.jtl", "jmeter-jtl") is None
    assert performance.collector_from_env(tmp_path / "r.xml", "junit-xml") is None


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    monkeypatch.setattr(
        live_client, "TRANSPORT", httpx.MockTransport(lambda r: httpx.Response(503))
    )


def test_k6_times_keep_their_fraction_on_every_python():
    from test_analytics_cli.live.performance import _k6_time

    assert _k6_time("2026-11-01T10:00:01.123456789Z").isoformat() == (
        "2026-11-01T10:00:01.123456+00:00"
    )
    assert _k6_time("2026-11-01T10:00:01.5Z").microsecond == 500000
