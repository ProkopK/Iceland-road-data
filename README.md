# Iceland road data

Records Icelandic road conditions, road weather and traffic counts every ~15 minutes,
because [umferdin.is](https://umferdin.is) (formerly road.is) only shows the current state.

A GitHub Actions workflow ([collect.yml](.github/workflows/collect.yml)) runs
[collect.py](collect.py) and commits the result to `data/`.

## Data

All times are UTC, which is also local time in Iceland all year.

Finished days are Parquet files. Today and yesterday are still CSV for `conditions`, `weather` and `polls`.

### `data/conditions/` – road conditions, changes only

One row when a segment's condition or registration time changes. It stays valid until the next row of the same segment.

| Column | Meaning |
|---|---|
| `polled_at` | when we saw the change |
| `segment_id`, `segment_name` | road segment; geometry is in `data/reference/segments_*.geojson` (`IDBUTUR`) |
| `registered_at` | when the road administration registered the condition |
| `surface` | see below |
| `extra` | additional information, e.g. `THOKA` (fog), `ELJAGANGUR` (snow showers), `ALLUR_AKSTUR_BANN` (all traffic prohibited) |
| `weight_limit` | e.g. `7TONN` |

| `surface` | Meaning |
|---|---|
| `GREIDFAERT` | easily passable |
| `HALKUBLETTIR` | spots of ice |
| `HALKA` | slippery |
| `FLUGHALT` | extremely slippery |
| `KRAP` | wet snow |
| `SNJOTHEKJA` | snow-covered |
| `OFAERT_VEDUR` | impassable, weather |
| `OFAERT_ANNAD` | impassable, other reason |
| `LOKAD` | closed |
| `EKKI_I_THJONUSTU` | not serviced |
| `OTHEKKT` | unknown |
| `REMOVED` | added by us: the segment is no longer in the feed |

These are the codes seen so far in December 2026; others may appear.

### `data/weather/` – road weather stations

`station_id`, `observed_at`, `wind_direction` (°), `wind_speed` and `wind_gust` (m/s, gust of the last 10 min),
`air_temp` and `road_temp` (°C), `humidity` (%), `cars_10min`, `cars_today` (since midnight).
Stations measure every 10 minutes but are only sampled when the collector runs.

### `data/traffic/` – traffic counts

`counter_id`, `direction_id`, `counted_at`, `cars`, `size_class`. Fetched once a day for the whole previous day,
so it does not depend on how often the collector runs.
Starts on 16 March 2026, the oldest day the source offered; conditions and weather start on 12 December 2026.

- `counted_at` is the **end** of the interval. Some counters report every 10 minutes, others every 15.
- The source has no value for 00:00, so daily sums are slightly too low.
- Some counters have no evening data: in December 2026, 18 of about 240 counter directions ended every day at
  16:00, 18:00 or 21:00 (e.g. 916, 917, 932), and a few others had gaps. Check coverage before comparing daily sums.
- Every day is fetched again after 7 days, in case data was delivered late.

### `data/polls/` – collector log

One row per run. An empty `conditions_as_of` or `weather_as_of` means that feed failed.
Use it to tell "nothing changed" from "the collector did not run".

### `data/reference/`

- `stations.csv`: weather stations. `segment_id` links them to road segments.
- `counters.csv`: traffic counters and directions. About half share their id with a weather station.
- `segments_<date>.geojson`: road segments. Ids change with each version, so old versions are kept.

## Example queries

Run with `uv run python -c 'import duckdb; print(duckdb.sql(open("query.sql").read()))'`.

Share of time per condition for each segment:

```sql
WITH states AS (
    SELECT segment_name, surface, polled_at AS since,
           coalesce(
               lead(polled_at) OVER (PARTITION BY segment_id ORDER BY polled_at),
               (SELECT max(polled_at) FROM 'data/polls/*.parquet')
           ) AS until
    FROM 'data/conditions/*.parquet'
)
SELECT segment_name, surface,
       round(100 * sum(epoch(until - since)) / sum(sum(epoch(until - since))) OVER (PARTITION BY segment_name), 1) AS percent
FROM states
WHERE surface <> 'REMOVED'
GROUP BY segment_name, surface
ORDER BY segment_name, percent DESC;
```

Average number of cars between 14:00 and 15:00:

```sql
WITH hourly AS (
    SELECT counter_id, direction_id, counted_at::DATE AS day, sum(cars) AS cars
    FROM 'data/traffic/*.parquet'
    WHERE counted_at::TIME > '14:00' AND counted_at::TIME <= '15:00'
    GROUP BY ALL
)
SELECT name, direction, round(avg(cars), 1) AS avg_cars, count(cars) AS days
FROM hourly
JOIN 'data/reference/counters.csv' USING (counter_id, direction_id)
GROUP BY ALL
ORDER BY avg_cars DESC;
```

## Running it yourself

```sh
uv run collect.py   # one collection run
uv run pytest       # tests
```

The script has no dependency on GitHub: on a server, run the same command every 15 minutes with cron or a systemd timer.

## Licence and attribution

Data: Icelandic Road and Coastal Administration (IRCA, Vegagerðin), datasets "Færð" (road conditions),
"Veður" (road weather) and "Umferðarteljarar" (traffic counters), obtained since 12 December 2026 from
[gagnaveita.vegagerdin.is](https://gagnaveita.vegagerdin.is), licensed under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
([terms](https://www.vegagerdin.is/vegagerdin/gagnasafn/vefthjonustur/terms-and-conditions)).
Columns were selected and renamed, and only changes are stored for road conditions.
IRCA does not endorse this project. Do not use this data for travel decisions; see [umferdin.is](https://umferdin.is).
