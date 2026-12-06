-- ============================================================
-- E-Sports Analytics - PostgreSQL schema and analytic views
-- Safe to re-run: CREATE IF NOT EXISTS + additive ALTERs + replace views.
-- ============================================================

CREATE TABLE IF NOT EXISTS streaming_batches (
    query_name TEXT NOT NULL,
    batch_id BIGINT NOT NULL,
    processed_at TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (query_name, batch_id)
);

CREATE TABLE IF NOT EXISTS match_analytics (
    match_id TEXT PRIMARY KEY,
    total_events BIGINT NOT NULL DEFAULT 0,
    champion_kills BIGINT NOT NULL DEFAULT 0,
    assists BIGINT NOT NULL DEFAULT 0,
    items_purchased BIGINT NOT NULL DEFAULT 0,
    wards_placed BIGINT NOT NULL DEFAULT 0,
    wards_destroyed BIGINT NOT NULL DEFAULT 0,
    elite_monster_kills BIGINT NOT NULL DEFAULT 0,
    buildings_destroyed BIGINT NOT NULL DEFAULT 0,
    skills_upgraded BIGINT NOT NULL DEFAULT 0,
    levels_gained BIGINT NOT NULL DEFAULT 0,
    match_duration_ms BIGINT,
    last_updated TIMESTAMP
);
ALTER TABLE match_analytics ADD COLUMN IF NOT EXISTS match_duration_ms BIGINT;

CREATE TABLE IF NOT EXISTS team_analytics (
    match_id TEXT NOT NULL,
    team_id INTEGER NOT NULL,
    team_events BIGINT NOT NULL DEFAULT 0,
    elite_monster_kills BIGINT NOT NULL DEFAULT 0,
    elite_monster_assists BIGINT NOT NULL DEFAULT 0,
    building_kills BIGINT NOT NULL DEFAULT 0,
    building_assists BIGINT NOT NULL DEFAULT 0,
    turret_plates_destroyed BIGINT NOT NULL DEFAULT 0,
    feat_updates BIGINT NOT NULL DEFAULT 0,
    objective_bounty_events BIGINT NOT NULL DEFAULT 0,
    last_updated TIMESTAMP,
    PRIMARY KEY (match_id, team_id)
);

CREATE TABLE IF NOT EXISTS team_minute_analytics (
    match_id TEXT NOT NULL,
    team_id INTEGER NOT NULL,
    game_minute INTEGER NOT NULL,
    kills BIGINT NOT NULL DEFAULT 0,
    deaths BIGINT NOT NULL DEFAULT 0,
    assists BIGINT NOT NULL DEFAULT 0,
    elite_monster_kills BIGINT NOT NULL DEFAULT 0,
    building_kills BIGINT NOT NULL DEFAULT 0,
    turret_plates BIGINT NOT NULL DEFAULT 0,
    gold_total BIGINT NOT NULL DEFAULT 0,
    last_updated TIMESTAMP,
    PRIMARY KEY (match_id, team_id, game_minute)
);

ALTER TABLE team_minute_analytics
ADD COLUMN IF NOT EXISTS assists BIGINT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS player_minute_analytics (
    match_id TEXT NOT NULL,
    participant_id INTEGER NOT NULL,
    game_minute INTEGER NOT NULL,
    actions BIGINT NOT NULL DEFAULT 0,
    kills BIGINT NOT NULL DEFAULT 0,
    deaths BIGINT NOT NULL DEFAULT 0,
    assists BIGINT NOT NULL DEFAULT 0,
    max_kill_streak BIGINT NOT NULL DEFAULT 0,
    max_multi_kill BIGINT NOT NULL DEFAULT 0,
    gold_total BIGINT NOT NULL DEFAULT 0,
    last_updated TIMESTAMP,
    PRIMARY KEY (match_id, participant_id, game_minute)
);
ALTER TABLE player_minute_analytics ADD COLUMN IF NOT EXISTS assists BIGINT NOT NULL DEFAULT 0;
ALTER TABLE player_minute_analytics ADD COLUMN IF NOT EXISTS gold_total BIGINT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS zone_team_analytics (
    match_id TEXT NOT NULL,
    team_id INTEGER NOT NULL,
    zone TEXT NOT NULL,
    kills BIGINT NOT NULL DEFAULT 0,
    deaths BIGINT NOT NULL DEFAULT 0,
    objectives BIGINT NOT NULL DEFAULT 0,
    last_updated TIMESTAMP,
    PRIMARY KEY (match_id, team_id, zone)
);

CREATE TABLE IF NOT EXISTS objective_timeline (
    match_id TEXT NOT NULL,
    event_id INTEGER NOT NULL,
    game_time_ms BIGINT NOT NULL,
    game_minute INTEGER,
    team_id INTEGER NOT NULL,
    objective_type TEXT NOT NULL,
    objective_detail TEXT,
    PRIMARY KEY (match_id, event_id)
);

-- Spark creates/replaces staging_* tables during each micro-batch.

-- Recreate these two dependent views because this revision adds columns.
DROP VIEW IF EXISTS v_standout_streaks;
DROP VIEW IF EXISTS v_player_summary;

-- Player match summary. APM denominator uses the actual GAME_END duration,
-- not the last minute in which that player happened to perform an action.
CREATE OR REPLACE VIEW v_player_summary AS
SELECT
    p.match_id,
    p.participant_id,
    CASE WHEN p.participant_id <= 5 THEN 100 ELSE 200 END AS team_id,
    SUM(p.kills) AS kills,
    SUM(p.deaths) AS deaths,
    ROUND(1.0 * SUM(p.kills) / NULLIF(SUM(p.deaths), 0), 2) AS kd_ratio,
    SUM(p.actions) AS total_actions,
    ROUND(1.0 * SUM(p.actions) / NULLIF(m.match_duration_ms / 60000.0, 0), 2) AS avg_apm,
    MAX(p.actions) AS peak_apm,
    MAX(p.max_kill_streak) AS max_kill_streak,
    MAX(p.max_multi_kill) AS max_multi_kill,
    SUM(p.assists) AS assists,
    MAX(p.gold_total) AS final_player_gold
FROM player_minute_analytics p
LEFT JOIN match_analytics m ON m.match_id = p.match_id
GROUP BY p.match_id, p.participant_id, m.match_duration_ms;

CREATE OR REPLACE VIEW v_standout_streaks AS
SELECT
    match_id, participant_id, team_id, max_kill_streak, max_multi_kill,
    CASE
        WHEN max_multi_kill >= 5 THEN 'PENTA_KILL'
        WHEN max_multi_kill >= 4 THEN 'QUADRA_KILL'
        WHEN max_kill_streak >= 5 THEN 'KILLING_SPREE'
        WHEN max_multi_kill >= 3 THEN 'TRIPLE_KILL'
    END AS streak_flag
FROM v_player_summary
WHERE max_multi_kill >= 3 OR max_kill_streak >= 5;

-- Team gold snapshots and minute-to-minute accumulation rate.
CREATE OR REPLACE VIEW v_team_gold_rate AS
SELECT
    match_id, team_id, game_minute, gold_total,
    ROUND(1.0 * (gold_total - LAG(gold_total) OVER w)
      / NULLIF(game_minute - LAG(game_minute) OVER w, 0), 1) AS gold_per_minute
FROM team_minute_analytics
WHERE gold_total > 0
WINDOW w AS (PARTITION BY match_id, team_id ORDER BY game_minute);

-- Player gold accumulation rate from per-player gold snapshots.
CREATE OR REPLACE VIEW v_player_gold_rate AS
SELECT
    match_id, participant_id, game_minute, gold_total,
    ROUND(1.0 * (gold_total - LAG(gold_total) OVER w)
      / NULLIF(game_minute - LAG(game_minute) OVER w, 0), 1) AS gold_per_minute
FROM player_minute_analytics
WHERE gold_total > 0
WINDOW w AS (PARTITION BY match_id, participant_id ORDER BY game_minute);

-- Three-minute momentum score. Gold advantage is scaled per 1,000 gold.
CREATE OR REPLACE VIEW v_team_momentum AS
WITH per_minute AS (
    SELECT
        match_id, game_minute,
        SUM(CASE team_id WHEN 100 THEN kills WHEN 200 THEN -kills ELSE 0 END) AS kill_diff,
        SUM(CASE team_id
            WHEN 100 THEN elite_monster_kills + building_kills + turret_plates
            WHEN 200 THEN -(elite_monster_kills + building_kills + turret_plates)
            ELSE 0 END) AS objective_diff,
        COALESCE(MAX(CASE WHEN team_id = 100 THEN gold_total END), 0)
          - COALESCE(MAX(CASE WHEN team_id = 200 THEN gold_total END), 0) AS gold_diff
    FROM team_minute_analytics
    GROUP BY match_id, game_minute
),
rolling AS (
    SELECT *,
        SUM(kill_diff) OVER w AS kill_diff_3min,
        SUM(objective_diff) OVER w AS objective_diff_3min
    FROM per_minute
    WINDOW w AS (PARTITION BY match_id ORDER BY game_minute RANGE BETWEEN 2 PRECEDING AND CURRENT ROW)
),
scored AS (
    SELECT *,
        kill_diff_3min + 2 * objective_diff_3min + gold_diff / 1000.0 AS momentum_score
    FROM rolling
),
leaders AS (
    SELECT *,
        CASE WHEN momentum_score > 0 THEN 100
             WHEN momentum_score < 0 THEN 200 END AS momentum_leader
    FROM scored
)
SELECT
    match_id, game_minute, kill_diff, objective_diff, gold_diff,
    kill_diff_3min, objective_diff_3min, momentum_score, momentum_leader,
    (momentum_leader IS NOT NULL
      AND LAG(momentum_leader) OVER (PARTITION BY match_id ORDER BY game_minute) IS NOT NULL
      AND momentum_leader <> LAG(momentum_leader) OVER (PARTITION BY match_id ORDER BY game_minute)
    ) AS momentum_swing
FROM leaders;

CREATE OR REPLACE VIEW v_team_efficiency AS
SELECT
    match_id, team_id,
    SUM(kills) AS kills,
    SUM(deaths) AS deaths,
    SUM(assists) AS assists,
    ROUND(1.0 * SUM(kills) / NULLIF(SUM(deaths), 0), 2) AS kd_ratio,
    ROUND(1.0 * (SUM(kills) + SUM(assists)) / NULLIF(SUM(deaths), 0), 2) AS kda_ratio,
    SUM(elite_monster_kills + building_kills + turret_plates) AS objectives,
    MAX(gold_total) AS final_gold
FROM team_minute_analytics
GROUP BY match_id, team_id;

CREATE OR REPLACE VIEW v_zone_efficiency AS
SELECT match_id, team_id, zone, kills, deaths, objectives,
       ROUND(1.0 * kills / NULLIF(deaths, 0), 2) AS kd_ratio
FROM zone_team_analytics;

CREATE OR REPLACE VIEW v_zone_efficiency_overall AS
SELECT zone, team_id,
       SUM(kills) AS kills, SUM(deaths) AS deaths, SUM(objectives) AS objectives,
       ROUND(1.0 * SUM(kills) / NULLIF(SUM(deaths), 0), 2) AS kd_ratio
FROM zone_team_analytics
GROUP BY zone, team_id;
