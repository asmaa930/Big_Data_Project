# Real-time Competitive E-Sports Match Telemetry Analytics

## Project Overview

This project implements a real-time analytics pipeline for competitive E-Sports match telemetry. Historical League of Legends match events are replayed as a continuous stream to simulate real-time data processing.

Apache Kafka streams the events, Apache NiFi performs the ETL, Apache Spark Structured Streaming performs the analytics, and PostgreSQL stores the results.

## Architecture

```text
Historical Parquet Dataset
          |
          v
    Python Producer  (key = matchId)
          |
          v
   Kafka (esports-events, 3 partitions)
          |
          v
       Apache NiFi  (ETL + data quality, failed events -> folder)
          |
          v
 Kafka (esports-events-cleaned, 1 partition)
          |
          v
 Spark Structured Streaming (dedup + windowed analytics, foreachBatch)
          |
          v
      PostgreSQL (tables + analytic views)
```

## Technologies

Python 3.14, Apache Kafka 4.4.0, Apache NiFi 2.13.0, Apache Spark 4.2.1, Java JDK 21, PostgreSQL 18.7, PySpark, Pandas, NumPy, PyArrow, kafka-python.

## Project Structure

```text
BigData_Project/
|-- tools/   (Java, Python, Kafka, Spark, NiFi, PostgreSQL)
|-- data/    (raw, processed, output, checkpoints)
|-- E-Sports-Analytics/
    |-- config/   database.properties(.example), kafka-server.properties, NiFi_Flow.json
    |-- sql/      schema.sql (tables + views), verify_results.sql
    |-- scripts/  reset_demo.ps1, verify_dataset.py
    |-- src/
        |-- producer/producer.py
        |-- nifi/scripts/clean_event.groovy
        |-- spark/streaming.py
        |-- database/postgres_config.py, postgres_writer.py
```

## Data Source

A historical Parquet dataset with 39,406 telemetry events (`data/raw/esports_events_raw.parquet`). The producer replays it at a configurable rate (default 100 events/second, `--rate N` to change). This is a real-time simulation, not a live game API.

## Setup

```powershell
pip install -r requirements.txt
```

1. Create the PostgreSQL database `esports_analytics`.
2. Copy `config/database.properties.example` to `config/database.properties` and enter your credentials (never commit this file).
3. Create all tables and views:

```powershell
psql -U postgres -d esports_analytics -f sql/schema.sql
```

4. (Recommended) check the dataset assumptions:

```powershell
python scripts/verify_dataset.py
```

If it reports that `teamId` of `BUILDING_KILL` is the killer's team, set `BUILDING_TEAMID_IS_OWNER = False` in `src/spark/streaming.py`.

## Kafka Topics

| Topic | Purpose | Partitions |
|---|---|---:|
| esports-events | Raw telemetry events (key = matchId) | 3 |
| esports-events-cleaned | ETL-processed events | 1 |

## Processing Pipeline

1. **Producer** - reads the Parquet file, converts events to JSON and publishes them to `esports-events`, keyed by `matchId` so each match keeps its event order.
2. **NiFi** - consumes `esports-events`, runs `clean_event.groovy` (fixes the `CHAMPION_KIL` typo, replaces `itemId = -1`, rejects missing identifiers and negative timestamps, records `dataQualityIssues`), publishes to `esports-events-cleaned`; rejected events are written to `data/output/nifi-failed`.
3. **Spark Structured Streaming** - reads `esports-events-cleaned`, parses JSON, validates, removes duplicates (stateful `dropDuplicates`) and, per micro-batch (`foreachBatch`), computes the analytics below. Progress is saved in a checkpoint.
4. **PostgreSQL** - every micro-batch is written to staging tables and merged in ONE transaction together with its registration in `streaming_batches` (replayed batches are skipped, so results are exactly-once).

## Analytics

Windowed analytics use a 1 game-minute tumbling window on game time (`timestamp / 60000`).

| Table | Content |
|---|---|
| match_analytics | events, kills, assists, items, wards, monsters, buildings per match |
| team_analytics | objective / building statistics per team |
| team_minute_analytics | per team per game-minute: kills, deaths, assists, objectives, team gold |
| player_minute_analytics | per player per game-minute: action count (APM proxy), kills, deaths, assists, gold snapshot, kill streak, multi-kill |
| zone_team_analytics | per team per map zone: kills, deaths, objectives |
| objective_timeline | objective control timestamps (monster / tower / plate, team, time) |

Derived views (PostgreSQL):

| View | Answers |
|---|---|
| v_team_momentum | rolling 3-minute kill / objective advantage plus current gold advantage and **momentum swings** |
| v_team_gold_rate | **gold accumulation rate** (gold per minute) per team |
| v_team_efficiency | team **K/D**, KDA, objectives, final gold |
| v_zone_efficiency / _overall | **team efficiency across map zones** |
| v_player_summary | player **K/D ratio, average and peak APM**, assists, final player gold and streaks |
| v_player_gold_rate | per-player **gold accumulation rate** (gold per minute) |
| v_standout_streaks | **standout player streaks** (kill streak >= 5, multi-kill >= 3) |

Notes:

- **APM** is an event-based proxy (items, skills, wards, champion assists/kills and objective actions); the dataset has no raw mouse/keyboard data. Average APM uses the `GAME_END` timestamp as match duration.
- **Deaths** are counted from `CHAMPION_KILLED`; kills are counted from `CHAMPION_KILL`; assists are counted from `CHAMPION_ASSIST` rows (not `numberOfAssists` on kill rows).
- `totalGold_1..10` are repeated player gold snapshots, not event deltas. The pipeline keeps the maximum snapshot per player/minute and derives gold rates with `LAG`; it never sums snapshots across events.
- **Map zones** are derived from `positionX/positionY` with fixed boundaries (see `zone_column` in `streaming.py`); they are an approximation. The event position is treated as the location for the kill/death zone and should be interpreted as an estimate.
- Building-event team attribution uses the killer's participant team first; when unavailable, it uses the validated owner-team inversion (`300 - teamId`).
- Participant slots 1-5 are mapped to team 100 and slots 6-10 to team 200, based on the dataset checks.

## Running the Project

Start the components in this order:

1. PostgreSQL (schema created, see Setup).
2. Kafka broker, then create the topics (`esports-events` with 3 partitions, `esports-events-cleaned` with 1).
3. NiFi service (verify the flow configuration and paths).
4. Spark Structured Streaming - from the project root `E-Sports-Analytics/`:

```powershell
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:<SPARK_VERSION>,org.postgresql:postgresql:<JDBC_VERSION> src/spark/streaming.py
```

(`python -m src.spark.streaming` also works if the Kafka connector and the PostgreSQL JDBC driver are in Spark's `jars` folder, or if you set `ESPORTS_SPARK_PACKAGES`.)

5. Start the NiFi flow processors.
6. Start the producer: `python src/producer/producer.py` (optional `--rate 200`).
7. Verify the results: `psql -U postgres -d esports_analytics -f sql/verify_results.sql`.

## Demo Reset

```text
scripts/reset_demo.ps1
```

Prepares a fresh demonstration: deletes Kafka records, resets the NiFi consumer group offsets, truncates all 7 PostgreSQL tables, removes the Spark checkpoint and clears failed NiFi files. It requires Spark and the producer to be stopped, a manual `STOPPED` confirmation for NiFi, and typing `RESET`.

**Important:** this script is destructive. Do not run it against an existing demo unless you intentionally want to clear Kafka records, offsets, PostgreSQL analytics and the Spark checkpoint. Keep the manual `STOPPED` confirmation for NiFi. After changing analytics logic, first plan a controlled replay/backfill: the existing Spark checkpoint and `streaming_batches` registrations can cause old micro-batches to be skipped, while a new query name can double-count additive metrics if pointed at the same populated tables.

## Important Notes

- The data source is historical; real-time behavior is simulated.
- `tools` and `data` live next to the repository; keep this structure when moving to another computer.
- `NiFi_Flow.json` and `kafka-server.properties` contain machine-specific paths (`D:\MyDocument\...`) that must be adjusted on another computer.
- Never publish `config/database.properties`.
