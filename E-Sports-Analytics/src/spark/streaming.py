
"""
Real-time E-Sports Match Telemetry Analytics - Spark Structured Streaming job.

Pipeline: Kafka (esports-events-cleaned) -> parse JSON -> validate ->
          de-duplicate -> per micro-batch analytics -> PostgreSQL

Run from the project root (E-Sports-Analytics/), e.g.
    python -m src.spark.streaming

Analytics produced:
  match_analytics
  team_analytics
  team_minute_analytics
  player_minute_analytics
  zone_team_analytics
  objective_timeline
"""

import os
import sys
from functools import reduce
from pathlib import Path

# Make `src.*` imports work from any working directory.
REPO_ROOT = Path(__file__).resolve().parents[2]

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.database.postgres_writer import TableSpec, save_streaming_batch


# ----------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[3]

CHECKPOINT_PATH = PROJECT_ROOT / "data" / "checkpoints" / "esports-stream"

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "esports-events-cleaned"

TRIGGER_INTERVAL = "5 seconds"

BLUE_TEAM = 100
RED_TEAM = 200

# In Riot timelines, teamId for building/turret events normally identifies
# the team that owns the destroyed structure.
BUILDING_TEAMID_IS_OWNER = True

# Events counted as player actions (APM proxy).
KILLER_ACTIONS = [
    "CHAMPION_KILL",
    "ELITE_MONSTER_KILL",
    "BUILDING_KILL",
    "TURRET_PLATE_DESTROYED",
    "WARD_KILL",
]

PARTICIPANT_ACTIONS = [
    "ITEM_PURCHASED",
    "ITEM_DESTROYED",
    "ITEM_SOLD",
    "ITEM_UNDO",
    "SKILL_LEVEL_UP",
    "WARD_PLACED",
    "CHAMPION_ASSIST",
    "ELITE_MONSTER_ASSIST",
    "BUILDING_ASSIST",
]

OBJECTIVE_TYPES = [
    "ELITE_MONSTER_KILL",
    "BUILDING_KILL",
    "TURRET_PLATE_DESTROYED",
]

TEAM_EVENT_TYPES = [
    "ELITE_MONSTER_KILL",
    "ELITE_MONSTER_ASSIST",
    "BUILDING_KILL",
    "BUILDING_ASSIST",
    "TURRET_PLATE_DESTROYED",
    "FEAT_UPDATE",
    "OBJECTIVE_BOUNTY_PRESTART",
    "OBJECTIVE_BOUNTY_START",
    "OBJECTIVE_BOUNTY_FINISH",
]

# Map geometry (Summoner's Rift).
MAP_SIZE = 14870
BASE_SIZE = 4500
MID_LANE_WIDTH = 1300
RIVER_WIDTH = 1300
LANE_EDGE_LOW = 4500
LANE_EDGE_HIGH = 10400


# ----------------------------------------------------------------------
# Spark session
# ----------------------------------------------------------------------

def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("EsportsTelemetryAnalytics")
        .config("spark.sql.shuffle.partitions", "4")
    )

    packages = os.environ.get("ESPORTS_SPARK_PACKAGES")

    if packages:
        builder = builder.config("spark.jars.packages", packages)

    return builder.getOrCreate()


# ----------------------------------------------------------------------
# Kafka source + JSON parsing
# ----------------------------------------------------------------------

def read_kafka_stream(spark):

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    return kafka_stream.select(
        F.col("value").cast("string").alias("value")
    )


def get_event_schema():

    return StructType([
        StructField("matchId", StringType(), True),
        StructField("eventId", IntegerType(), True),
        StructField("timestamp", LongType(), True),
        StructField("gameStartTimestamp", LongType(), True),
        StructField("type", StringType(), True),

        # Player and team information.
        StructField("teamId", DoubleType(), True),
        StructField("killerTeamId", DoubleType(), True),
        StructField("participantId", DoubleType(), True),
        StructField("killerId", DoubleType(), True),
        StructField("victimId", DoubleType(), True),
        StructField("winningTeam", DoubleType(), True),

        # Event details.
        StructField("itemId", DoubleType(), True),
        StructField("monsterType", StringType(), True),
        StructField("monsterSubType", StringType(), True),
        StructField("buildingType", StringType(), True),
        StructField("towerType", StringType(), True),
        StructField("laneType", StringType(), True),
        StructField("wardType", StringType(), True),
        StructField("skillSlot", DoubleType(), True),

        # Combat analytics.
        StructField("numberOfAssists", DoubleType(), True),
        StructField("killStreakLength", DoubleType(), True),
        StructField("multiKillLength", DoubleType(), True),

        # Gold analytics.
        StructField("goldGain", DoubleType(), True),

        *[
            StructField(f"totalGold_{i}", LongType(), True)
            for i in range(1, 11)
        ],

        *[
            StructField(f"currentGold_{i}", LongType(), True)
            for i in range(1, 11)
        ],

        # Map analytics.
        StructField("positionX", DoubleType(), True),
        StructField("positionY", DoubleType(), True),

        *[
            StructField(f"positionX_{i}", LongType(), True)
            for i in range(1, 11)
        ],

        *[
            StructField(f"positionY_{i}", LongType(), True)
            for i in range(1, 11)
        ],

        # NiFi ETL metadata.
        StructField("etlProcessed", BooleanType(), True),
        StructField("dataQualityIssues", ArrayType(StringType()), True),
    ])


def parse_json_events(events):

    return events.select(
        F.from_json(F.col("value"), get_event_schema()).alias("event")
    ).select("event.*")


def prepare_events(parsed_events):
    """Drop events that cannot be identified."""

    return parsed_events.filter(
        F.col("matchId").isNotNull()
        & F.col("eventId").isNotNull()
        & F.col("type").isNotNull()
    )


def remove_duplicates(valid_events):
    """De-duplicate events across micro-batches."""

    return valid_events.dropDuplicates(["matchId", "eventId"])


# ----------------------------------------------------------------------
# Feature enrichment
# ----------------------------------------------------------------------

def team_of_participant(participant):
    """Participants 1-5 are team 100; participants 6-10 are team 200."""

    return (
        F.when(participant.between(1, 5), F.lit(BLUE_TEAM))
        .when(participant.between(6, 10), F.lit(RED_TEAM))
    )


def zone_column(x, y):
    """Classify an (x, y) map position into a coarse map zone."""

    owner_blue_base = (x < BASE_SIZE) & (y < BASE_SIZE)

    owner_red_base = (
        (x > MAP_SIZE - BASE_SIZE)
        & (y > MAP_SIZE - BASE_SIZE)
    )

    mid_lane = F.abs(x - y) < MID_LANE_WIDTH
    river = F.abs(x + y - MAP_SIZE) < RIVER_WIDTH

    top_lane = (
        ((x < LANE_EDGE_LOW) & (y >= LANE_EDGE_LOW))
        | ((y > LANE_EDGE_HIGH) & (x <= LANE_EDGE_HIGH))
    )

    bot_lane = (
        ((y < LANE_EDGE_LOW) & (x >= LANE_EDGE_LOW))
        | ((x > LANE_EDGE_HIGH) & (y <= LANE_EDGE_HIGH))
    )

    return (
        F.when(x.isNull() | y.isNull(), F.lit(None).cast("string"))
        .when(owner_blue_base, "BLUE_BASE")
        .when(owner_red_base, "RED_BASE")
        .when(mid_lane, "MID_LANE")
        .when(river, "RIVER")
        .when(top_lane, "TOP_LANE")
        .when(bot_lane, "BOT_LANE")
        .when(x + y < MAP_SIZE, "BLUE_JUNGLE")
        .otherwise("RED_JUNGLE")
    )


def enrich_events(events):
    """Add derived columns used by all analytics."""

    event_type = F.col("type")

    def participant_id(name):
        return F.when(
            F.col(name).between(1, 10),
            F.col(name).cast("int")
        )

    building_fallback = (
        F.lit(RED_TEAM + BLUE_TEAM) - F.col("teamId")
        if BUILDING_TEAMID_IS_OWNER
        else F.col("teamId")
    )

    enriched = (
        events

        # Game-minute window.
        .withColumn(
            "game_minute",
            F.floor(F.col("timestamp") / 60000).cast("int")
        )

        # Player IDs.
        .withColumn("killer_pid", participant_id("killerId"))
        .withColumn("victim_pid", participant_id("victimId"))
        .withColumn("part_pid", participant_id("participantId"))

        # Player teams.
        .withColumn(
            "killer_team",
            team_of_participant(F.col("killer_pid"))
        )
        .withColumn(
            "victim_team",
            team_of_participant(F.col("victim_pid"))
        )

        # Player who performed the action.
        # Prefer killerId, then fall back to participantId.
        .withColumn(
            "actor_pid",
            F.when(
                event_type.isin(*KILLER_ACTIONS),
                F.coalesce(
                    F.col("killer_pid"),
                    F.col("part_pid")
                )
            )
            .when(
                event_type.isin(*PARTICIPANT_ACTIONS),
                F.coalesce(
                    F.col("part_pid"),
                    F.col("killer_pid")
                )
            )
        )

        # Team attribution for objective events.
        .withColumn(
            "attributed_team_raw",
            F.when(
                event_type.isin(
                    "ELITE_MONSTER_KILL",
                    "ELITE_MONSTER_ASSIST"
                ),
                F.coalesce(
                    F.col("killerTeamId"),
                    F.col("killer_team"),
                    team_of_participant(F.col("part_pid"))
                )
            )
            .when(
                event_type.isin(
                    "BUILDING_KILL",
                    "BUILDING_ASSIST",
                    "TURRET_PLATE_DESTROYED"
                ),
                F.coalesce(
                    F.col("killer_team"),
                    building_fallback
                )
            )
            .otherwise(F.col("teamId"))
            .cast("int")
        )
        .withColumn(
            "attributed_team",
            F.when(
                F.col("attributed_team_raw").isin(
                    BLUE_TEAM,
                    RED_TEAM
                ),
                F.col("attributed_team_raw")
            )
        )

        .withColumn(
            "zone",
            zone_column(
                F.col("positionX"),
                F.col("positionY")
            )
        )
    )

    return enriched.drop("attributed_team_raw")


# ----------------------------------------------------------------------
# Analytics helpers
# ----------------------------------------------------------------------

def count_type(*types):
    return F.sum(
        F.when(F.col("type").isin(*types), 1).otherwise(0)
    )


# ----------------------------------------------------------------------
# Match analytics
# ----------------------------------------------------------------------

def calculate_match_analytics(events):
    """Match totals; GAME_END supplies the authoritative duration."""

    return (
        events
        .groupBy("matchId")
        .agg(
            F.count("*").alias("total_events"),
            count_type("CHAMPION_KILL").alias("champion_kills"),
            count_type("CHAMPION_ASSIST").alias("assists"),
            count_type("ITEM_PURCHASED").alias("items_purchased"),
            count_type("WARD_PLACED").alias("wards_placed"),
            count_type("WARD_KILL").alias("wards_destroyed"),
            count_type("ELITE_MONSTER_KILL").alias("elite_monster_kills"),
            count_type("BUILDING_KILL").alias("buildings_destroyed"),
            count_type("SKILL_LEVEL_UP").alias("skills_upgraded"),
            count_type("LEVEL_UP").alias("levels_gained"),
            F.max(
                F.when(
                    F.col("type") == "GAME_END",
                    F.col("timestamp")
                )
            ).cast("long").alias("match_duration_ms"),
        )
        .withColumn("last_updated", F.current_timestamp())
        .withColumnRenamed("matchId", "match_id")
    )


# ----------------------------------------------------------------------
# Team analytics
# ----------------------------------------------------------------------

def calculate_team_analytics(events):

    return (
        events
        .filter(F.col("type").isin(*TEAM_EVENT_TYPES))
        .filter(F.col("attributed_team").isNotNull())
        .groupBy("matchId", "attributed_team")
        .agg(
            F.count("*").alias("team_events"),
            count_type("ELITE_MONSTER_KILL").alias("elite_monster_kills"),
            count_type("ELITE_MONSTER_ASSIST").alias("elite_monster_assists"),
            count_type("BUILDING_KILL").alias("building_kills"),
            count_type("BUILDING_ASSIST").alias("building_assists"),
            count_type("TURRET_PLATE_DESTROYED").alias("turret_plates_destroyed"),
            count_type("FEAT_UPDATE").alias("feat_updates"),
            count_type(
                "OBJECTIVE_BOUNTY_PRESTART",
                "OBJECTIVE_BOUNTY_START",
                "OBJECTIVE_BOUNTY_FINISH"
            ).alias("objective_bounty_events"),
        )
        .withColumn("last_updated", F.current_timestamp())
        .withColumnRenamed("matchId", "match_id")
        .withColumnRenamed("attributed_team", "team_id")
    )


# ----------------------------------------------------------------------
# Team per game-minute
# ----------------------------------------------------------------------

TEAM_MINUTE_METRICS = [
    "kills",
    "deaths",
    "assists",
    "elite_monster_kills",
    "building_kills",
    "turret_plates",
    "gold_total",
]


def _team_minute_rows(df, team_expr, **values):
    """Select rows in the common match/team/minute/metrics shape."""

    columns = [
        F.col("matchId").alias("match_id"),
        team_expr.cast("int").alias("team_id"),
        F.col("game_minute"),
    ]

    for metric in TEAM_MINUTE_METRICS:
        columns.append(
            values.get(metric, F.lit(0)).cast("long").alias(metric)
        )

    return (
        df.select(*columns)
        .filter(F.col("team_id").isin(BLUE_TEAM, RED_TEAM))
        .filter(F.col("game_minute").isNotNull())
    )


def _team_gold(first_participant):
    """Sum totalGold for the five players on one team."""

    return reduce(
        lambda left, right: left + right,
        [
            F.coalesce(
                F.col(f"totalGold_{i}"),
                F.lit(0)
            )
            for i in range(
                first_participant,
                first_participant + 5
            )
        ]
    )


def calculate_team_minute_analytics(events):

    
    # Champion kills: use killerId, then participantId as fallback.
    kills = (
        events
        .filter(F.col("type") == "CHAMPION_KILL")
        .withColumn(
            "kill_actor_pid",
            F.coalesce(
                F.col("killer_pid"),
                F.col("part_pid")
            )
        )
        .withColumn(
            "kill_team",
            team_of_participant(F.col("kill_actor_pid"))
        )
        .filter(F.col("kill_team").isNotNull())
    )


    deaths = events.filter(
        F.col("type") == "CHAMPION_KILLED"
    )

    deaths = (
        deaths
        .withColumn(
            "death_pid",
            F.when(
                F.col("victim_pid").isNotNull(),
                F.col("victim_pid")
            ).otherwise(F.col("part_pid"))
        )
        .withColumn(
            "death_team",
            team_of_participant(F.col("death_pid"))
        )
    )

    assists = events.filter(
        F.col("type") == "CHAMPION_ASSIST"
    )

    objectives = (
        events
        .filter(F.col("type").isin(*OBJECTIVE_TYPES))
        .filter(F.col("attributed_team").isNotNull())
    )

    has_gold_snapshot = reduce(
        lambda left, right: left | right,
        [
            F.col(f"totalGold_{i}").isNotNull()
            for i in range(1, 11)
        ],
    )

    gold = events.filter(has_gold_snapshot)

    parts = [
        _team_minute_rows(
            kills,
            F.col("kill_team"),
            kills=F.lit(1)
        ),

        _team_minute_rows(
            deaths,
            F.col("death_team"),
            deaths=F.lit(1)
        ),

        _team_minute_rows(
            assists,
            team_of_participant(F.col("part_pid")),
            assists=F.lit(1)
        ),

        _team_minute_rows(
            objectives,
            F.col("attributed_team"),
            elite_monster_kills=F.when(
                F.col("type") == "ELITE_MONSTER_KILL", 1
            ).otherwise(0),
            building_kills=F.when(
                F.col("type") == "BUILDING_KILL", 1
            ).otherwise(0),
            turret_plates=F.when(
                F.col("type") == "TURRET_PLATE_DESTROYED", 1
            ).otherwise(0),
        ),

        _team_minute_rows(
            gold,
            F.lit(BLUE_TEAM),
            gold_total=_team_gold(1)
        ),

        _team_minute_rows(
            gold,
            F.lit(RED_TEAM),
            gold_total=_team_gold(6)
        ),
    ]

    aggregations = [
        F.sum(metric).alias(metric)
        for metric in TEAM_MINUTE_METRICS
        if metric != "gold_total"
    ]

    aggregations.append(
        F.max("gold_total").alias("gold_total")
    )

    return (
        reduce(DataFrame.unionByName, parts)
        .groupBy("match_id", "team_id", "game_minute")
        .agg(*aggregations)
        .withColumn("last_updated", F.current_timestamp())
    )


# ----------------------------------------------------------------------
# Player per game-minute (APM, K/D, streaks)
# ----------------------------------------------------------------------

PLAYER_METRICS = [
    "actions",
    "kills",
    "deaths",
    "assists",
    "max_kill_streak",
    "max_multi_kill",
    "gold_total",
]


def _player_minute_rows(df, participant_expr, **values):

    columns = [
        F.col("matchId").alias("match_id"),
        participant_expr.cast("int").alias("participant_id"),
        F.col("game_minute"),
    ]

    for metric in PLAYER_METRICS:
        columns.append(
            values.get(metric, F.lit(0)).cast("long").alias(metric)
        )

    return (
        df.select(*columns)
        .filter(F.col("participant_id").isNotNull())
        .filter(F.col("game_minute").isNotNull())
    )


def calculate_player_minute_analytics(events):
    """Calculate player actions, kills, deaths, assists and combat records."""

    # Champion kills: prefer killerId, with participantId as fallback.
    kills = (
        events
        .filter(F.col("type") == "CHAMPION_KILL")
        .withColumn(
            "kill_actor_pid",
            F.coalesce(
                F.col("killer_pid"),
                F.col("part_pid")
            )
        )
    )

    # Champion deaths.
    deaths = (
        events
        .filter(F.col("type") == "CHAMPION_KILLED")
        .withColumn(
            "death_pid",
            F.coalesce(
                F.col("victim_pid"),
                F.col("part_pid")
            )
        )
    )

    # Champion assists.
    assists = events.filter(
        F.col("type") == "CHAMPION_ASSIST"
    )

    # Multi-kill data exists in CHAMPION_SPECIAL_KILL.
    # participantId identifies the player credited with the event.
    multi_kills = (
        events
        .filter(
            (F.col("type") == "CHAMPION_SPECIAL_KILL")
            & F.col("multiKillLength").isNotNull()
            & (F.col("multiKillLength") > 1)
        )
    )

    parts = [
        # Player actions (APM proxy).
        _player_minute_rows(
            events.filter(
                F.col("actor_pid").isNotNull()
            ),
            F.col("actor_pid"),
            actions=F.lit(1)
        ),

        # Champion kills and kill streaks.
        _player_minute_rows(
            kills.filter(
                F.col("kill_actor_pid").isNotNull()
            ),
            F.col("kill_actor_pid"),
            kills=F.lit(1),
            max_kill_streak=F.coalesce(
                F.col("killStreakLength"),
                F.lit(0)
            ),
        ),

        # Multi-kills: use participantId, not killerId.
        _player_minute_rows(
            multi_kills.filter(
                F.col("part_pid").isNotNull()
            ),
            F.col("part_pid"),
            max_multi_kill=F.col("multiKillLength"),
        ),

        # Deaths.
        _player_minute_rows(
            deaths,
            F.col("death_pid"),
            deaths=F.lit(1)
        ),

        # Assists.
        _player_minute_rows(
            assists,
            F.col("part_pid"),
            assists=F.lit(1)
        ),
    ]

    # totalGold_N is a repeated snapshot, not an event delta.
    # Keep the maximum snapshot for each player/minute.
    for participant in range(1, 11):

        gold_rows = events.filter(
            F.col(f"totalGold_{participant}").isNotNull()
        )

        parts.append(
            _player_minute_rows(
                gold_rows,
                F.lit(participant),
                gold_total=F.col(
                    f"totalGold_{participant}"
                ),
            )
        )

    return (
        reduce(DataFrame.unionByName, parts)
        .groupBy(
            "match_id",
            "participant_id",
            "game_minute"
        )
        .agg(
            F.sum("actions").alias("actions"),
            F.sum("kills").alias("kills"),
            F.sum("deaths").alias("deaths"),
            F.sum("assists").alias("assists"),
            F.max("max_kill_streak").alias("max_kill_streak"),
            F.max("max_multi_kill").alias("max_multi_kill"),
            F.max("gold_total").alias("gold_total"),
        )
        .withColumn("last_updated", F.current_timestamp())
    )


# ----------------------------------------------------------------------
# Team per map zone
# ----------------------------------------------------------------------

ZONE_METRICS = [
    "kills",
    "deaths",
    "objectives",
]


def _zone_rows(df, team_expr, **values):

    columns = [
        F.col("matchId").alias("match_id"),
        team_expr.cast("int").alias("team_id"),
        F.col("zone"),
    ]

    for metric in ZONE_METRICS:
        columns.append(
            values.get(metric, F.lit(0)).cast("long").alias(metric)
        )

    return (
        df.select(*columns)
        .filter(F.col("team_id").isin(BLUE_TEAM, RED_TEAM))
        .filter(F.col("zone").isNotNull())
    )


def calculate_zone_analytics(events):

    champion_kills = events.filter(
        F.col("type") == "CHAMPION_KILL"
    )

    champion_deaths = (
        events
        .filter(F.col("type") == "CHAMPION_KILLED")
        .withColumn(
            "death_pid",
            F.when(
                F.col("victim_pid").isNotNull(),
                F.col("victim_pid")
            ).otherwise(F.col("part_pid"))
        )
        .withColumn(
            "death_team",
            team_of_participant(F.col("death_pid"))
        )
    )

    objectives = events.filter(
        F.col("type").isin(*OBJECTIVE_TYPES)
    )

    parts = [
        _zone_rows(
            champion_kills,
            F.col("killer_team"),
            kills=F.lit(1)
        ),

        _zone_rows(
            champion_deaths,
            F.col("death_team"),
            deaths=F.lit(1)
        ),

        _zone_rows(
            objectives,
            F.col("attributed_team"),
            objectives=F.lit(1)
        ),
    ]

    return (
        reduce(DataFrame.unionByName, parts)
        .groupBy("match_id", "team_id", "zone")
        .agg(
            F.sum("kills").alias("kills"),
            F.sum("deaths").alias("deaths"),
            F.sum("objectives").alias("objectives"),
        )
        .withColumn("last_updated", F.current_timestamp())
    )


# ----------------------------------------------------------------------
# Objective control timeline
# ----------------------------------------------------------------------

def calculate_objective_timeline(events):

    return (
        events
        .filter(F.col("type").isin(*OBJECTIVE_TYPES))
        .filter(F.col("attributed_team").isNotNull())
        .filter(F.col("timestamp").isNotNull())
        .select(
            F.col("matchId").alias("match_id"),
            F.col("eventId").cast("int").alias("event_id"),
            F.col("timestamp").alias("game_time_ms"),
            F.col("game_minute"),
            F.col("attributed_team").alias("team_id"),
            F.col("type").alias("objective_type"),
            F.concat_ws(
                " / ",
                F.col("monsterType"),
                F.col("monsterSubType"),
                F.col("buildingType"),
                F.col("towerType"),
                F.col("laneType"),
            ).alias("objective_detail"),
        )
    )


# ----------------------------------------------------------------------
# Micro-batch processing
# ----------------------------------------------------------------------

def build_table_specs(events):

    return [
        TableSpec(
            "match_analytics",
            calculate_match_analytics(events),
            ["match_id"],
            max_columns=["match_duration_ms"],
        ),

        TableSpec(
            "team_analytics",
            calculate_team_analytics(events),
            ["match_id", "team_id"],
        ),

        TableSpec(
            "team_minute_analytics",
            calculate_team_minute_analytics(events),
            ["match_id", "team_id", "game_minute"],
            max_columns=["gold_total"],
        ),

        TableSpec(
            "player_minute_analytics",
            calculate_player_minute_analytics(events),
            ["match_id", "participant_id", "game_minute"],
            max_columns=[
                "max_kill_streak",
                "max_multi_kill",
                "gold_total"
            ],
        ),

        TableSpec(
            "zone_team_analytics",
            calculate_zone_analytics(events),
            ["match_id", "team_id", "zone"],
        ),

        TableSpec(
            "objective_timeline",
            calculate_objective_timeline(events),
            ["match_id", "event_id"],
            mode="insert_ignore",
        ),
    ]


def process_batch(batch_dataframe, batch_id):

    # Cache the micro-batch because several analytics use it.
    events = enrich_events(batch_dataframe).persist()
    specs = []

    try:
        specs = build_table_specs(events)

        for spec in specs:
            spec.dataframe = spec.dataframe.persist()

        save_streaming_batch(
            specs,
            batch_dataframe.sparkSession,
            batch_id
        )

    finally:
        for spec in specs:
            spec.dataframe.unpersist()

        events.unpersist()


# ----------------------------------------------------------------------
# Start streaming
# ----------------------------------------------------------------------

def start_streaming(spark):

    events = read_kafka_stream(spark)
    parsed_events = parse_json_events(events)
    valid_events = prepare_events(parsed_events)
    unique_events = remove_duplicates(valid_events)

    query = (
        unique_events.writeStream
        .foreachBatch(process_batch)
        .option(
            "checkpointLocation",
            str(CHECKPOINT_PATH)
        )
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    return query


def main():

    spark = create_spark_session()

    query = start_streaming(spark)

    query.awaitTermination()


if __name__ == "__main__":
    main()
