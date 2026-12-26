"""Unit tests for run-based export: RunManifest parsing, window/scope derivation,
stable-signal seed query, and Grafana run annotations."""

from __future__ import annotations

from datetime import datetime

import pytest

from telemetry_export.export_core.flux_builder import build_seed_flux_query_from_plan
from telemetry_export.export_core.models import ApiError, Resolution, SignalsQuery
from telemetry_export.export_core.query_plan import build_query_plan
from telemetry_export.export_core.run_export import (
    build_run_annotations,
    build_signals_request_from_run,
    parse_run_manifest,
    run_provenance,
)


def _manifest_body(**overrides):
    body = {
        "schema_version": 1,
        "run_id": "bioreactor-telemetry-01ABC",
        "started_at_epoch_ms": 1_711_929_600_000,  # 2024-04-01T00:00:00Z
        "ended_at_epoch_ms": 1_711_933_200_000,  # 2024-04-01T01:00:00Z
        "polling_interval_ms": 2000,
        "runtime_names": ["bioreactor-telemetry"],
        "runtime_version": "0.1.24",
        "label": "campaign-A",
        "tag_scope": {"provider_ids": ["bread0"], "device_ids": ["rlht0"], "signal_ids": []},
        "markers": [
            {"sequence": 1, "category": "run_opened", "type": "", "occurred_at_epoch_ms": 1_711_929_600_000},
            {
                "sequence": 4,
                "category": "annotation",
                "type": "sample",
                "occurred_at_epoch_ms": 1_711_931_400_000,
                "payload": {"volume_ml": 5},
            },
        ],
    }
    body.update(overrides)
    return body


def test_parse_run_manifest_round_trip():
    run = parse_run_manifest(_manifest_body())
    assert run.run_id == "bioreactor-telemetry-01ABC"
    assert run.started_at_epoch_ms == 1_711_929_600_000
    assert run.ended_at_epoch_ms == 1_711_933_200_000
    assert run.polling_interval_ms == 2000
    assert run.provider_ids == ["bread0"]
    assert run.has_scope is True
    assert len(run.markers) == 2
    assert run.markers[1].type == "sample"
    assert run.markers[1].payload == {"volume_ml": 5}


def test_parse_run_manifest_rejects_missing_run_id_and_bad_window():
    with pytest.raises(ApiError):
        parse_run_manifest(_manifest_body(run_id=""))
    with pytest.raises(ApiError):
        parse_run_manifest(_manifest_body(ended_at_epoch_ms=1_711_929_500_000))  # end < start
    with pytest.raises(ApiError):
        parse_run_manifest("not-an-object")


@pytest.mark.parametrize("version", [2, 99, 0, -5])
def test_parse_run_manifest_rejects_an_unsupported_schema_version(version):
    # anolishq/anolis-telemetry-export#96: any integer was read with v1 rules.
    with pytest.raises(ApiError) as error:
        parse_run_manifest(_manifest_body(schema_version=version))
    assert (error.value.status, error.value.code) == (400, "invalid_argument")
    assert "run.schema_version" in error.value.message
    assert "supported: 1" in error.value.message


def test_parse_run_manifest_defaults_an_omitted_schema_version_to_1():
    body = _manifest_body()
    del body["schema_version"]
    assert parse_run_manifest(body).schema_version == 1


def test_parse_run_manifest_refuses_a_zero_length_run():
    # anolishq/anolis-telemetry-export#104: the window is half-open, so
    # ended == started is empty; it failed later with a time_range error.
    with pytest.raises(ApiError) as error:
        parse_run_manifest(_manifest_body(ended_at_epoch_ms=1_711_929_600_000))
    assert (error.value.status, error.value.code) == (400, "invalid_argument")
    assert "run.ended_at_epoch_ms" in error.value.message
    assert "time_range" not in error.value.message


@pytest.mark.parametrize("now_epoch_ms", [1_711_929_600_000, 1_711_929_000_000])
def test_an_open_run_not_started_before_now_is_refused_by_its_run_fields(now_epoch_ms):
    run = parse_run_manifest(_manifest_body(ended_at_epoch_ms=None))
    with pytest.raises(ApiError) as error:
        build_signals_request_from_run(
            run, resolution={"mode": "raw_event"}, fmt="json", columns=None, now_epoch_ms=now_epoch_ms
        )
    assert (error.value.status, error.value.code) == (400, "invalid_argument")
    assert "run.started_at_epoch_ms" in error.value.message
    assert "time_range" not in error.value.message


def test_a_one_millisecond_run_is_still_accepted():
    run = parse_run_manifest(_manifest_body(ended_at_epoch_ms=1_711_929_600_001))
    request = build_signals_request_from_run(
        run, resolution={"mode": "raw_event"}, fmt="json", columns=None, now_epoch_ms=0
    )
    window = request["time_range"]
    assert datetime.fromisoformat(window["end"].replace("Z", "+00:00")) > datetime.fromisoformat(
        window["start"].replace("Z", "+00:00")
    )


def test_open_run_has_no_scope_flag_and_null_end():
    run = parse_run_manifest(
        _manifest_body(ended_at_epoch_ms=None, tag_scope={"provider_ids": [], "device_ids": [], "signal_ids": []})
    )
    assert run.ended_at_epoch_ms is None
    assert run.has_scope is False


def test_build_signals_request_derives_half_open_window_and_scope():
    run = parse_run_manifest(_manifest_body())
    request = build_signals_request_from_run(
        run, resolution={"mode": "raw_event"}, fmt="json", columns=None, now_epoch_ms=9_999_999_999_999
    )
    # Window comes straight from the run; end is exclusive (Flux range semantics).
    assert request["time_range"]["start"] == "2024-04-01T00:00:00Z"
    assert request["time_range"]["end"] == "2024-04-01T01:00:00Z"
    assert request["selector"]["provider_ids"] == ["bread0"]
    assert request["selector"]["runtime_names"] == ["bioreactor-telemetry"]


def test_open_run_export_window_ends_at_now():
    run = parse_run_manifest(_manifest_body(ended_at_epoch_ms=None))
    request = build_signals_request_from_run(
        run, resolution={"mode": "raw_event"}, fmt="json", columns=None, now_epoch_ms=1_711_940_400_000
    )
    assert request["time_range"]["end"] == "2024-04-01T03:00:00Z"  # now, since the run is open


def test_seed_flux_query_is_last_before_window_over_scope():
    run = parse_run_manifest(_manifest_body())
    # Seed window: a lookback ending exactly at run_start.
    seed_query = SignalsQuery(
        start=__import__("datetime").datetime(2024, 3, 31, 23, 0, tzinfo=__import__("datetime").timezone.utc),
        end=__import__("datetime").datetime(2024, 4, 1, 0, 0, tzinfo=__import__("datetime").timezone.utc),
        resolution=Resolution(mode="raw_event"),
        fmt="json",
        columns=["timestamp", "value"],
        runtime_names=run.runtime_names,
        provider_ids=run.provider_ids,
        device_ids=run.device_ids,
        signal_ids=run.signal_ids,
        original_request={},
    )
    flux = build_seed_flux_query_from_plan(build_query_plan(seed_query, "anolis"))
    assert "|> tail(n: 1)" in flux
    assert 'r._measurement == "anolis_signal"' in flux
    assert 'r.provider_id == "bread0"' in flux
    assert 'stop: time(v: "2024-04-01T00:00:00Z")' in flux  # seed window stops at run_start


def test_build_run_annotations_region_plus_markers():
    run = parse_run_manifest(_manifest_body())
    assert run.ended_at_epoch_ms is not None
    annotations = build_run_annotations(run, resolved_end_epoch_ms=run.ended_at_epoch_ms)
    region = annotations[0]
    assert region["isRegion"] is True
    assert region["time"] == 1_711_929_600_000
    assert region["timeEnd"] == 1_711_933_200_000
    assert "anolis-run" in region["tags"] and run.run_id in region["tags"]
    assert region["text"] == "campaign-A"
    # One annotation per marker, point-shaped.
    sample = next(a for a in annotations if "sample" in a["tags"])
    assert sample["time"] == 1_711_931_400_000
    assert "isRegion" not in sample


def test_a_manifest_from_before_the_rename_still_gives_its_label():
    body = _manifest_body()
    body["experiment_label"] = body.pop("label")
    run = parse_run_manifest(body)
    assert run.label == "campaign-A"
    assert run_provenance(run, resolved_end_epoch_ms=1_711_933_200_000)["label"] == "campaign-A"


def test_label_wins_over_the_old_name_when_both_are_present():
    run = parse_run_manifest(_manifest_body(experiment_label="old"))
    assert run.label == "campaign-A"


def test_provenance_writes_label_and_not_the_old_name():
    run = parse_run_manifest(_manifest_body())
    prov = run_provenance(run, resolved_end_epoch_ms=1_711_933_200_000)
    assert prov["label"] == "campaign-A"
    assert "experiment_label" not in prov


def test_run_provenance_carries_polling_interval_for_boundary_fuzz():
    run = parse_run_manifest(_manifest_body())
    assert run.ended_at_epoch_ms is not None
    prov = run_provenance(run, resolved_end_epoch_ms=run.ended_at_epoch_ms)
    assert prov["polling_interval_ms"] == 2000
    assert prov["is_open"] is False
    assert prov["tag_scope"]["provider_ids"] == ["bread0"]
    assert prov["schema_version"] == 1


def _load_fetch_run_manifest():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "scripts" / "fetch-run-manifest.py"
    spec = importlib.util.spec_from_file_location("fetch_run_manifest", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _stub_runtime(monkeypatch: pytest.MonkeyPatch, module, run_id: str) -> None:
    # Shaped like the runtime's responses: RuntimeStatusResponse and the Run
    # object carry no runtime name (anolishq/anolis-telemetry-export#101).
    responses = {
        "/v0/runtime/status": {
            "status": {"code": "OK", "message": "ok"},
            "version": "0.1.55",
            "mode": "IDLE",
            "uptime_seconds": 12,
            "polling_interval_ms": 500,
            "providers": [],
            "device_count": 0,
        },
        f"/v0/runs/{run_id}": {
            "run": {
                "run_id": run_id,
                "started_at_epoch_ms": 1_711_929_600_000,
                "ended_at_epoch_ms": 1_711_933_200_000,
                "polling_interval_ms": 500,
                "runtime_version": "0.1.55",
                "label": "",
                "tag_scope": {"provider_ids": ["sim0"], "device_ids": [], "signal_ids": []},
            }
        },
        f"/v0/runs/{run_id}/events": {"events": []},
    }
    monkeypatch.setattr(module, "_get_json", lambda _base, path, _token, **_kw: responses[path.split("?")[0]])


def test_fetch_run_manifest_scopes_to_the_runtime_named_in_the_run_id(monkeypatch: pytest.MonkeyPatch):
    module = _load_fetch_run_manifest()
    run_id = "bench-a-01J9ZQ4Y7K3M8N2P5R6S7T8V9W"
    _stub_runtime(monkeypatch, module, run_id)

    manifest = module.build_manifest("http://127.0.0.1:8080", run_id, None)

    assert manifest["runtime_names"] == ["bench-a"]


def test_fetch_run_manifest_writes_the_runtime_label(monkeypatch: pytest.MonkeyPatch):
    module = _load_fetch_run_manifest()
    run_id = "bench-a-01J9ZQ4Y7K3M8N2P5R6S7T8V9W"
    _stub_runtime(monkeypatch, module, run_id)

    manifest = module.build_manifest("http://127.0.0.1:8080", run_id, None)
    assert manifest["label"] == ""
    assert "experiment_label" not in manifest


def test_fetch_run_manifest_reads_the_label_from_a_runtime_before_0_9(monkeypatch: pytest.MonkeyPatch):
    module = _load_fetch_run_manifest()
    run_id = "bench-a-01J9ZQ4Y7K3M8N2P5R6S7T8V9W"
    _stub_runtime(monkeypatch, module, run_id)
    original = module._get_json

    def old_runtime(base, path, token, **kw):
        body = original(base, path, token, **kw)
        if "run" in body and isinstance(body["run"], dict) and "label" in body["run"]:
            run = dict(body["run"])
            run["experiment_label"] = "from-0.8"
            del run["label"]
            return {**body, "run": run}
        return body

    monkeypatch.setattr(module, "_get_json", old_runtime)
    manifest = module.build_manifest("http://127.0.0.1:8080", run_id, None)
    assert manifest["label"] == "from-0.8"
    assert "experiment_label" not in manifest


def test_fetch_run_manifest_refuses_an_unscoped_manifest(monkeypatch: pytest.MonkeyPatch):
    module = _load_fetch_run_manifest()
    run_id = "not-a-minted-run-id"
    _stub_runtime(monkeypatch, module, run_id)

    with pytest.raises(RuntimeError, match="--runtime-name"):
        module.build_manifest("http://127.0.0.1:8080", run_id, None)


def _stub_paged_runtime(monkeypatch: pytest.MonkeyPatch, module, run_id: str, event_count: int) -> list[str]:
    """A runtime that pages /events as the runtime's handler does: limit
    defaults to 200 and is capped at 1000, offset defaults to 0."""
    from urllib.parse import parse_qs, urlsplit

    events = [
        {"sequence": n, "category": "annotation", "type": "mark", "occurred_at_epoch_ms": 1_711_929_600_000 + n}
        for n in range(1, event_count + 1)
    ]
    requests: list[str] = []

    def get_json(_base, path, _token, **_kw):
        requests.append(path)
        url = urlsplit(path)
        if url.path == f"/v0/runs/{run_id}":
            return {
                "run": {
                    "run_id": run_id,
                    "started_at_epoch_ms": 1_711_929_600_000,
                    "ended_at_epoch_ms": 1_711_933_200_000,
                    "tag_scope": {"provider_ids": ["sim0"]},
                }
            }
        query = parse_qs(url.query)
        limit = min(int(query.get("limit", ["200"])[0]), 1000)
        offset = int(query.get("offset", ["0"])[0])
        page = events[offset : offset + limit]
        return {"status": {"code": "OK"}, "events": page, "count": len(page)}

    monkeypatch.setattr(module, "_get_json", get_json)
    return requests


@pytest.mark.parametrize("event_count", [250, 2500, 1000, 0])
def test_fetch_run_manifest_reads_every_page_of_events(monkeypatch: pytest.MonkeyPatch, event_count):
    # anolishq/anolis-telemetry-export#102: one unpaged request kept the first
    # 200 events and dropped the rest without a word.
    module = _load_fetch_run_manifest()
    run_id = "bench-a-01J9ZQ4Y7K3M8N2P5R6S7T8V9W"
    _stub_paged_runtime(monkeypatch, module, run_id, event_count)

    manifest = module.build_manifest("http://127.0.0.1:8080", run_id, None)

    assert [m["sequence"] for m in manifest["markers"]] == list(range(1, event_count + 1))


def test_fetch_run_manifest_refuses_a_runtime_that_ignores_offset(monkeypatch: pytest.MonkeyPatch):
    module = _load_fetch_run_manifest()
    run_id = "bench-a-01J9ZQ4Y7K3M8N2P5R6S7T8V9W"
    page = [{"sequence": n, "occurred_at_epoch_ms": n} for n in range(1, 1001)]

    def get_json(_base, path, _token, **_kw):
        if "/events" in path:
            return {"events": page}
        return {"run": {"run_id": run_id, "started_at_epoch_ms": 1, "ended_at_epoch_ms": 2}}

    monkeypatch.setattr(module, "_get_json", get_json)
    with pytest.raises(RuntimeError, match="offset"):
        module.build_manifest("http://127.0.0.1:8080", run_id, None)


def test_fetch_run_manifest_still_omits_markers_without_the_events_endpoint(monkeypatch: pytest.MonkeyPatch):
    from urllib.error import HTTPError

    module = _load_fetch_run_manifest()
    run_id = "bench-a-01J9ZQ4Y7K3M8N2P5R6S7T8V9W"

    def get_json(_base, path, _token, **_kw):
        if "/events" in path:
            raise HTTPError(path, 404, "Not Found", {}, None)  # type: ignore[arg-type]
        return {"run": {"run_id": run_id, "started_at_epoch_ms": 1, "ended_at_epoch_ms": 2}}

    monkeypatch.setattr(module, "_get_json", get_json)
    assert module.build_manifest("http://127.0.0.1:8080", run_id, None)["markers"] == []


def test_provisioned_dashboard_annotations_reach_every_panel():
    # anolishq/anolis-telemetry-export#103: Grafana reads any annotation
    # `filter` as a panel filter; with exclude false it shows the annotation
    # only on the panels in `ids`, so an empty list hides it everywhere.
    # "All panels" is no `filter` key at all.
    import json
    from pathlib import Path

    dashboards = sorted((Path(__file__).resolve().parents[2] / "grafana" / "dashboards").glob("*.json"))
    assert dashboards
    for path in dashboards:
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        panel_ids = {panel["id"] for panel in dashboard.get("panels", [])}
        for annotation in dashboard.get("annotations", {}).get("list", []):
            panel_filter = annotation.get("filter")
            if panel_filter is None:
                continue
            shown_on = set(panel_filter.get("ids", []))
            if not panel_filter.get("exclude", False):
                assert shown_on & panel_ids, f"{path.name}: {annotation['name']!r} is shown on no panel"
            else:
                assert panel_ids - shown_on, f"{path.name}: {annotation['name']!r} is hidden from every panel"
