-- Run after Spark has finished processing the intended replay:
-- psql -U postgres -d esports_analytics -f sql/verify_results.sql

-- 1) Current aggregate totals. Compare total_events with the number of unique
-- (matchId,eventId) rows that successfully reached the cleaned Kafka topic.
SELECT COUNT(*) AS matches,
       SUM(total_events) AS events_persisted,
       SUM(champion_kills) AS champion_kill_events,
       SUM(assists) AS champion_assist_events,
       COUNT(*) FILTER (WHERE match_duration_ms IS NULL) AS matches_missing_game_end
FROM match_analytics;

-- 2) Check batch registrations per query (batch_id repeats are valid across
-- different query_name values).
SELECT query_name, COUNT(*) AS registered_batches,
       COUNT(DISTINCT batch_id) AS distinct_batch_ids
FROM streaming_batches
GROUP BY query_name
ORDER BY query_name;

-- 3) Kill and death totals across independently attributed analytics tables.
-- Differences can occur only when an event lacks a valid participant ID/team.
SELECT
  (SELECT COALESCE(SUM(kills), 0) FROM team_minute_analytics) AS team_kills,
  (SELECT COALESCE(SUM(kills), 0) FROM player_minute_analytics) AS player_kills,
  (SELECT COALESCE(SUM(deaths), 0) FROM team_minute_analytics) AS team_deaths,
  (SELECT COALESCE(SUM(deaths), 0) FROM player_minute_analytics) AS player_deaths;

-- 4) Assist attribution: match count is CHAMPION_ASSIST event rows;
-- team/player totals count only rows with valid participantId (1..10).
SELECT
  (SELECT COALESCE(SUM(assists), 0) FROM match_analytics) AS match_assist_events,
  (SELECT COALESCE(SUM(assists), 0) FROM team_minute_analytics) AS team_assists,
  (SELECT COALESCE(SUM(assists), 0) FROM player_minute_analytics) AS player_assists;

-- 5) Confirm minute/player rows and gold snapshots exist.
SELECT COUNT(*) AS player_minute_rows,
       COUNT(*) FILTER (WHERE gold_total > 0) AS rows_with_gold,
       MAX(max_kill_streak) AS best_kill_streak,
       MAX(max_multi_kill) AS best_multi_kill
FROM player_minute_analytics;

-- 6) Match durations must be sourced from GAME_END; inspect missing values.
SELECT match_id, match_duration_ms,
       ROUND(match_duration_ms / 60000.0, 2) AS duration_minutes
FROM match_analytics
ORDER BY match_id;

-- 7) Example derived analytics.
SELECT * FROM v_player_summary ORDER BY avg_apm DESC NULLS LAST LIMIT 15;
SELECT * FROM v_standout_streaks ORDER BY max_kill_streak DESC LIMIT 15;
SELECT * FROM v_team_gold_rate ORDER BY match_id, team_id, game_minute LIMIT 20;
SELECT * FROM v_player_gold_rate ORDER BY match_id, participant_id, game_minute LIMIT 20;
SELECT * FROM v_team_momentum WHERE momentum_swing ORDER BY match_id, game_minute LIMIT 20;
SELECT * FROM v_team_efficiency ORDER BY match_id, team_id LIMIT 20;
SELECT * FROM v_zone_efficiency_overall ORDER BY zone, team_id;
SELECT * FROM objective_timeline ORDER BY match_id, game_time_ms LIMIT 20;

-- 8) Identify duplicate logical keys (should return no rows).
SELECT match_id, participant_id, game_minute, COUNT(*)
FROM player_minute_analytics
GROUP BY match_id, participant_id, game_minute
HAVING COUNT(*) > 1;



