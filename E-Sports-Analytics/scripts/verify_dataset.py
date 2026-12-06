"""
Dataset sanity checks - run BEFORE the pipeline (from the project root):

    python scripts/verify_dataset.py

Checks:
  1. (matchId, eventId) is unique  -> required by the Spark de-duplication
  2. which event types exist       -> e.g. is CHAMPION_ASSIST present?
  3. who owns `teamId` of BUILDING_KILL (the destroyed building's team or
     the killer's team?) -> decides BUILDING_TEAMID_IS_OWNER in streaming.py
"""

from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_PATH = PROJECT_ROOT / "data" / "raw" / "esports_events_raw.parquet"

df = pd.read_parquet(
    DATA_PATH,
    columns=[
        "matchId", "eventId", "type", "teamId", "killerId",
        "winningTeam", "numberOfAssists",
    ],
)

print("rows:", len(df), "| matches:", df.matchId.nunique())

dups = df.duplicated(["matchId", "eventId"]).sum()
print("duplicate (matchId, eventId):", dups, "(must be 0 unless duplicates were injected on purpose)")

print("\nEvent types:")
print(df.type.value_counts().to_string())

print("\nCHAMPION_ASSIST events:", (df.type == "CHAMPION_ASSIST").sum())
print("sum(numberOfAssists) on CHAMPION_KILL:",
      df.loc[df.type == "CHAMPION_KILL", "numberOfAssists"].sum())

# --- BUILDING_KILL team ownership test ---------------------------------
winner = (
    df.dropna(subset=["winningTeam"])
    .groupby("matchId").winningTeam.first()
)

buildings = df[df.type == "BUILDING_KILL"]

by_team = (
    buildings.groupby(["matchId", "teamId"]).size()
    .unstack(fill_value=0)
    .join(winner, how="inner")
)

if {100.0, 200.0}.issubset(by_team.columns):
    blue_more = by_team[100.0] > by_team[200.0]
    agree = (blue_more == (by_team.winningTeam == 100)).mean()

    print(f"\nShare of matches where the team with more BUILDING_KILL(teamId) won: {agree:.2f}")

    if agree < 0.3:
        print("-> teamId is the building OWNER  => keep BUILDING_TEAMID_IS_OWNER = True")
    elif agree > 0.7:
        print("-> teamId is the KILLER's team   => set BUILDING_TEAMID_IS_OWNER = False")
    else:
        print("-> inconclusive; inspect the data manually")
