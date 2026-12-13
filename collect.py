"""Collect Icelandic road conditions, road weather and traffic counts.

Run this every ~15 minutes. All timestamps are stored as UTC without a suffix,
which is also local time in Iceland all year round.
"""

import csv
import json
import sys
import tempfile
import traceback
import urllib.parse
import urllib.request
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

BASE = "https://gagnaveita.vegagerdin.is"
DATA = Path(__file__).parent / "data"

# Columns of the files that grow during the day, with their Parquet types.
SCHEMAS = {
    "conditions": {
        "polled_at": "TIMESTAMP",
        "segment_id": "BIGINT",
        "segment_name": "VARCHAR",
        "registered_at": "TIMESTAMP",
        "surface": "VARCHAR",
        "extra": "VARCHAR",
        "weight_limit": "VARCHAR",
    },
    "weather": {
        "station_id": "INTEGER",
        "observed_at": "TIMESTAMP",
        "wind_direction": "DOUBLE",
        "wind_speed": "DOUBLE",
        "wind_gust": "DOUBLE",
        "air_temp": "DOUBLE",
        "road_temp": "DOUBLE",
        "humidity": "DOUBLE",
        "cars_10min": "INTEGER",
        "cars_today": "INTEGER",
    },
    "polls": {
        "polled_at": "TIMESTAMP",
        "conditions_as_of": "TIMESTAMP",
        "weather_as_of": "TIMESTAMP",
    },
}


# --- helpers ---------------------------------------------------------------


def fetch(path: str, **params) -> str:
    url = f"{BASE}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    request = urllib.request.Request(url, headers={"User-Agent": "road-data-collector"})
    with urllib.request.urlopen(request, timeout=90) as response:
        return response.read().decode("utf-8")


def fetch_layer(layer: str, output_format: str, **params) -> str:
    return fetch(
        "/geoserver/gis/ows",
        service="WFS",
        version="1.1.0",
        request="GetFeature",
        typeName=f"gis:{layer}",
        outputFormat=output_format,
        **params,
    )


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, columns, rows: list[dict], append: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    header = not (append and path.exists())
    with path.open("a" if append else "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, columns, lineterminator="\n")
        if header:
            writer.writeheader()
        writer.writerows(rows)


def day_file(dataset: str, day: date) -> Path:
    return DATA / dataset / f"{day}.csv"


def text(value) -> str:
    """The value as it reads back from a CSV file."""
    return "" if value is None else str(value)


# --- every poll ------------------------------------------------------------


def condition_changes(previous: list[dict], current: list[dict], polled_at: str) -> list[dict]:
    """Rows to log: new or changed segments, plus a REMOVED row for vanished ones."""

    def content(row):
        return {k: v for k, v in row.items() if k != "polled_at"}

    before = {row["segment_id"]: row for row in previous}
    now = {row["segment_id"] for row in current}
    changed = [
        row
        for row in current
        if row["segment_id"] not in before or content(row) != content(before[row["segment_id"]])
    ]
    removed = [
        {
            "polled_at": polled_at,
            "segment_id": row["segment_id"],
            "segment_name": row["segment_name"],
            "registered_at": "",
            "surface": "REMOVED",
            "extra": "",
            "weight_limit": "",
        }
        for row in previous
        if row["segment_id"] not in now
    ]
    return changed + removed


def poll_conditions(now: datetime) -> str:
    """Log changed road conditions. Returns when the feed was generated."""
    polled_at = now.isoformat()
    feed = json.loads(fetch("/api/faerd2017_1"))
    current = [
        {
            "polled_at": polled_at,
            "segment_id": str(int(r["IdButur"])),
            "segment_name": text(r["FulltNafnButs"]),
            "registered_at": text(r["DagsSkrad"]).removesuffix("Z"),
            "surface": text(r["AstandYfirbord"]),
            "extra": text(r["AstandVidbotaruppl"]),
            "weight_limit": text(r["AsthungiAudkenni"]),
        }
        for r in feed
    ]
    state_file = DATA / "state" / "conditions.csv"
    previous = read_csv(state_file)
    # A truncated answer would otherwise be logged as hundreds of removed segments.
    if not current or len(current) < len(previous) / 2:
        raise ValueError(f"got {len(current)} segments, expected about {len(previous)}")

    columns = SCHEMAS["conditions"]
    changes = condition_changes(previous, current, polled_at)
    if changes:
        write_csv(day_file("conditions", now.date()), columns, changes, append=True)
        write_csv(state_file, columns, current)
    print(f"conditions: {len(current)} segments, {len(changes)} changes")
    return max(r["DagsKeyrtUt"] for r in feed).removesuffix("Z")


def poll_weather(now: datetime) -> str:
    """Log new weather observations. Returns the time of the newest one."""
    feed = json.loads(fetch("/api/vedur2014_1"))
    rows = [
        {
            "station_id": str(r["Nr"]),
            "observed_at": datetime.strptime(r["Dags"], "%d.%m.%Y %H:%M:%S").isoformat(),
            "wind_direction": r["Vindatt"],
            "wind_speed": r["Vindhradi"],
            "wind_gust": r["Vindhvida"],
            "air_temp": r["Hiti"],
            "road_temp": r["Veghiti"],
            "humidity": r["Raki"],
            "cars_10min": r["Umf10Min"],
            "cars_today": r["UmfSum"],
        }
        for r in feed
    ]
    today, yesterday = now.date(), now.date() - timedelta(days=1)
    seen = {
        (row["station_id"], row["observed_at"])
        for day in (yesterday, today)
        for row in read_csv(day_file("weather", day))
    }
    # Broken stations keep reporting an old observation; those are not new data.
    new = [
        row
        for row in rows
        if row["observed_at"] >= yesterday.isoformat()
        and (row["station_id"], row["observed_at"]) not in seen
    ]
    if new:
        write_csv(day_file("weather", today), SCHEMAS["weather"], new, append=True)
    print(f"weather: {len(rows)} stations, {len(new)} new observations")
    return max(row["observed_at"] for row in rows)


# --- once a day ------------------------------------------------------------


def update_reference() -> None:
    folder = DATA / "reference"
    stations = [
        {
            "station_id": r["Nr"],
            "name": r["Nafn"],
            "lat": r["Breidd"],
            "lon": r["Lengd"],
            "elevation": r["Haed"],
            "segment_id": r["IdButur1"] and int(r["IdButur1"]),
            "segment_id_2": r["IdButur2"] and int(r["IdButur2"]),
            "met_office_id": r["Nr_Vedurstofa"],
        }
        for r in sorted(json.loads(fetch("/api/vedur2014_1")), key=lambda r: r["Nr"])
    ]
    write_csv(folder / "stations.csv", stations[0], stations)

    layer = fetch_layer(
        "umf_talningar_stefnugreint_stadir", "application/json", srsName="EPSG:4326"
    )
    counters = [
        {
            "counter_id": p["IDSTOD"],
            "direction_id": p["IDSTEFNA"],
            "name": p["NAFN"],
            "direction": p["STEFNA_TXT"],
            "lat": f["geometry"]["coordinates"][1],
            "lon": f["geometry"]["coordinates"][0],
        }
        for f in json.loads(layer)["features"]
        for p in [f["properties"]]
    ]
    counters.sort(key=lambda c: (c["counter_id"], c["direction_id"]))
    write_csv(folder / "counters.csv", counters[0], counters)

    # Segment ids change with each published version, so every version is kept.
    segments = fetch_layer(
        "faerdferlar2017_1",
        "application/json",
        srsName="EPSG:4326",
        cql_filter="NAKVAEMNIFERLIS=0",
    )
    version = max(f["properties"]["DAGSFERILS"] for f in json.loads(segments)["features"])
    path = folder / f"segments_{version[:10]}.geojson"
    if not path.exists():
        path.write_text(segments, encoding="utf-8")


def compact(today: date) -> None:
    """Convert finished days to Parquet. Yesterday stays CSV: poll_weather reads it."""
    for dataset, schema in SCHEMAS.items():
        for path in sorted((DATA / dataset).glob("*.csv")):
            if date.fromisoformat(path.stem) < today - timedelta(days=1):
                duckdb.read_csv(str(path), header=True, columns=schema).write_parquet(
                    str(path.with_suffix(".parquet")), compression="zstd"
                )
                path.unlink()


def fetch_traffic(day: date) -> None:
    answer = fetch_layer(
        "umf_talningar_stefnugreint",
        "csv",
        cql_filter=f"DAGS >= '{day}T00:00:00Z' AND DAGS < '{day + timedelta(days=1)}T00:00:00Z'",
    )
    # Errors arrive as XML with status 200; a day without any rows is not plausible.
    if not answer.startswith("FID,") or answer.count("\n") < 2:
        raise ValueError(f"no traffic data for {day}: {answer[:200]!r}")
    path = DATA / "traffic" / f"{day}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        raw = Path(tmp) / "traffic.csv"
        raw.write_text(answer, encoding="utf-8")
        rows = duckdb.read_csv(str(raw), header=True, all_varchar=True).project("""
            IDSTOD::INTEGER AS counter_id,
            IDSTEFNA::INTEGER AS direction_id,
            DAGS::TIMESTAMP AS counted_at,
            UMFERD::INTEGER AS cars,
            STAERDARFLOKKUR AS size_class
        """)
        rows.order("counter_id, direction_id, counted_at").write_parquet(
            str(path), compression="zstd"
        )
    print(f"traffic: saved {day}")


def daily(today: date) -> None:
    update_reference()
    compact(today)
    # Oldest first, so yesterday's file only exists once everything else worked.
    # The day 7 days ago is always fetched again in case data was delivered late.
    for age in range(7, 0, -1):
        day = today - timedelta(days=age)
        if age == 7 or not (DATA / "traffic" / f"{day}.parquet").exists():
            fetch_traffic(day)


# ---------------------------------------------------------------------------


def attempt(step, *args):
    """Run one step so that its failure does not stop the others."""
    try:
        return True, step(*args)
    except Exception:
        traceback.print_exc()
        return False, None


def main(now: datetime) -> bool:
    conditions_ok, conditions_as_of = attempt(poll_conditions, now)
    weather_ok, weather_as_of = attempt(poll_weather, now)
    poll = {
        "polled_at": now.isoformat(),
        "conditions_as_of": conditions_as_of,
        "weather_as_of": weather_as_of,
    }
    write_csv(day_file("polls", now.date()), SCHEMAS["polls"], [poll], append=True)

    daily_ok = True
    yesterday = now.date() - timedelta(days=1)
    # Wait until 03:00 to give the counters time to deliver the previous day.
    if now.hour >= 3 and not (DATA / "traffic" / f"{yesterday}.parquet").exists():
        daily_ok, _ = attempt(daily, now.date())
    return conditions_ok and weather_ok and daily_ok


if __name__ == "__main__":
    sys.exit(0 if main(datetime.now(UTC).replace(tzinfo=None, microsecond=0)) else 1)
