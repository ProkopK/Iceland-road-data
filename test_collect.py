import json
from datetime import datetime

import duckdb
import pytest

import collect

NOON = datetime(2026, 12, 12, 12, 0)


def segment(id, surface="GREIDFAERT", registered="2026-12-12T08:00:00Z"):
    return {
        "IdButur": float(id),
        "FulltNafnButs": f"Vegur {id}, \"kafli\"",
        "DagsSkrad": registered,
        "AstandYfirbord": surface,
        "AstandVidbotaruppl": None,
        "AsthungiAudkenni": None,
        "DagsKeyrtUt": "2026-12-12T11:58:00Z",
    }


def station(id, time="12.12.2026 11:50:00"):
    return {
        "Nr": id, "Nafn": f"Stöð {id}", "Dags": time, "Vindatt": 90, "Vindhradi": 5.5,
        "Vindhvida": 8.0, "Hiti": -1.5, "Veghiti": None, "Raki": 90.0, "Umf10Min": 3,
        "UmfSum": 100, "Breidd": 64.0, "Lengd": -21.0, "Haed": None, "IdButur1": 1.0,
        "IdButur2": None, "Nr_Vedurstofa": None,
    }  # fmt: skip


@pytest.fixture
def feeds(tmp_path, monkeypatch):
    """Serves fake feeds; tests change the returned dict."""
    feeds = {
        "/api/faerd2017_1": [segment(1), segment(2), segment(3)],
        "/api/vedur2014_1": [station(10), station(11)],
    }

    def fake_fetch(path, **params):
        if isinstance(feeds[path], Exception):
            raise feeds[path]
        return json.dumps(feeds[path])

    monkeypatch.setattr(collect, "DATA", tmp_path)
    monkeypatch.setattr(collect, "fetch", fake_fetch)
    monkeypatch.setattr(collect, "daily", lambda today: None)
    return feeds


def rows(dataset, day="2026-12-12"):
    return collect.read_csv(collect.DATA / dataset / f"{day}.csv")


def test_unchanged_feeds_write_only_the_poll_log(feeds):
    assert collect.main(NOON)
    assert collect.main(NOON.replace(minute=15))
    assert len(rows("conditions")) == 3
    assert len(rows("weather")) == 2
    assert len(rows("polls")) == 2


def test_changed_and_removed_segments_are_logged_once(feeds):
    collect.main(NOON)
    feeds["/api/faerd2017_1"] = [segment(1, "HALKA"), segment(2)]
    collect.main(NOON.replace(minute=15))
    collect.main(NOON.replace(minute=30))
    new = [(r["segment_id"], r["surface"]) for r in rows("conditions")[3:]]
    assert new == [("1", "HALKA"), ("3", "REMOVED")]


def test_renewed_registration_is_logged(feeds):
    collect.main(NOON)
    feeds["/api/faerd2017_1"][0] = segment(1, registered="2026-12-12T12:10:00Z")
    collect.main(NOON.replace(minute=15))
    assert rows("conditions")[3]["registered_at"] == "2026-12-12T12:10:00"


@pytest.mark.parametrize("answer", [[], [segment(1)]])
def test_truncated_conditions_are_rejected(feeds, answer):
    collect.main(NOON)
    feeds["/api/faerd2017_1"] = answer
    assert not collect.main(NOON.replace(minute=15))
    assert len(rows("conditions")) == 3
    assert rows("polls")[1]["conditions_as_of"] == ""


def test_one_failing_feed_does_not_block_the_other(feeds):
    feeds["/api/faerd2017_1"] = OSError("down")
    assert not collect.main(NOON)
    assert len(rows("weather")) == 2
    assert rows("polls")[0]["weather_as_of"] == "2026-12-12T11:50:00"


def test_weather_not_repeated_after_midnight_and_stale_stations_skipped(feeds):
    feeds["/api/vedur2014_1"] = [station(10, "12.12.2026 23:50:00"), station(11, "01.12.2026 00:00:00")]
    collect.main(datetime(2026, 12, 12, 23, 55))
    collect.main(datetime(2026, 12, 13, 0, 10))
    assert [r["station_id"] for r in rows("weather")] == ["10"]
    assert rows("weather", "2026-12-13") == []


def test_compact_keeps_all_rows_and_types(feeds):
    collect.main(NOON)
    collect.compact(datetime(2026, 12, 13).date())
    assert len(rows("weather")) == 2  # yesterday is not converted yet
    collect.compact(datetime(2026, 12, 14).date())
    assert rows("weather") == []
    path = collect.DATA / "conditions" / "2026-12-12.parquet"
    result = duckdb.sql(f"SELECT segment_id, segment_name, registered_at, extra FROM '{path}' ORDER BY 1")
    conditions = result.fetchall()
    assert len(conditions) == 3
    assert conditions[0] == (1, 'Vegur 1, "kafli"', datetime(2026, 12, 12, 8), None)
    weather = duckdb.sql(f"SELECT count(*) FROM '{collect.DATA}/weather/*.parquet'").fetchall()
    assert weather == [(2,)]
