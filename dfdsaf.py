import os
import io
import json
import time
import boto3
import requests
import pandas as pd
from datetime import datetime, timedelta

# S3 client
s3 = boto3.client("s3")

# Environment variables for flexibility
SOURCE_BUCKET = os.environ.get("SOURCE_BUCKET")
SOURCE_KEY = os.environ.get("SOURCE_KEY")
DEST_BUCKET = os.environ.get("DEST_BUCKET")
DEST_PREFIX = os.environ.get("DEST_PREFIX")

API_URL = "https://api-nba-v1.p.rapidapi.com/players/statistics"
API_KEY = os.environ.get("RAPIDAPI_KEY")  # store securely in Lambda environment variables
API_HOST = "api-nba-v1.p.rapidapi.com"

def lambda_handler(event, context):
    # 1️⃣ Load parquet file from S3
    print("Reading parquet from S3...")
    response = s3.get_object(Bucket=SOURCE_BUCKET, Key=SOURCE_KEY)
    parquet_bytes = response["Body"].read()
    df = pd.read_parquet(io.BytesIO(parquet_bytes))

    # 2️⃣ Filter for today's games
    yesterday = (datetime.utcnow() - timedelta(days=1)).strftime("%m-%d-%Y")
    today = datetime.utcnow().strftime("%m-%d-%Y")
    df_today = df[df["date"] == today]

    if df_today.empty:
        print(f"No games found for {today}. Exiting.")
        return {"status": "no_games"}

    game_ids = df_today["game_id"].unique().tolist()
    print(f"Found {len(game_ids)} games for {today}")

    # 3️⃣ Call API for each game
    headers = {
        "x-rapidapi-key": API_KEY,
        "x-rapidapi-host": API_HOST,
    }

    all_game_data = []

    for game_id in game_ids:
        params = {"game": game_id}
        try:
            res = requests.get(API_URL, headers=headers, params=params, timeout=10)
            res.raise_for_status()
            data = res.json()

            current_game = df.loc[df["game_id"] == game_id].iloc[0]
        
            if "response" in data:
                for player_stat in data["response"]:

                    if player_stat["team"]["id"] == current_game["home_team_id"]:
                        isHome = True
                        opp_code = current_game["away_team_code"]
                        opp_id = current_game["away_team_id"]
                    else:
                        isHome = False
                        opp_code = current_game["home_team_code"]
                        opp_id = current_game["home_team_id"]


                    # Extract only the desired fields
                    flat = {
                        "stat_id": int(f"{player_stat['game']['id']}{player_stat['player']['id']}"),
                        "game_id": player_stat["game"]["id"],
                        "game_date": yesterday,
                        "player_id": player_stat["player"]["id"],
                        "opp_id": opp_id,
                        "opp_code": opp_code,
                        "team_id": player_stat["team"]["id"],
                        "team_code": player_stat["team"]["code"],
                        "home": isHome,
                        "firstname": player_stat["player"]["firstname"],
                        "lastname": player_stat["player"]["lastname"],
                        "points": player_stat.get("points"),
                        "pos": player_stat.get("pos"),
                        "min": player_stat.get("min"),
                        "fgm": player_stat.get("fgm"),
                        "fga": player_stat.get("fga"),
                        "fgp": player_stat.get("fgp"),
                        "ftm": player_stat.get("ftm"),
                        "fta": player_stat.get("fta"),
                        "ftp": player_stat.get("ftp"),
                        "tpm": player_stat.get("tpm"),
                        "tpa": player_stat.get("tpa"),
                        "tpp": player_stat.get("tpp"),
                        "offReb": player_stat.get("offReb"),
                        "defReb": player_stat.get("defReb"),
                        "totReb": player_stat.get("totReb"),
                        "assists": player_stat.get("assists"),
                        "pFouls": player_stat.get("pFouls"),
                        "steals": player_stat.get("steals"),
                        "turnovers": player_stat.get("turnovers"),
                        "blocks": player_stat.get("blocks"),
                        "plusMinus": player_stat.get("plusMinus"),
                        "comment": player_stat.get("comment")
                    }
                    all_game_data.append(flat)

            # 1-second delay between API calls
            time.sleep(1)

        except Exception as e:
            print(f"Error fetching data for game {game_id}: {e}")

    # 4️⃣ Combine all data into one DataFrame
    if not all_game_data:
        print("No data fetched from API.")
        return {"status": "no_data"}

    df_combined = pd.DataFrame(all_game_data)

    # 5️⃣ Save to parquet in memory
    buffer = io.BytesIO()
    df_combined.to_parquet(buffer, index=False)
    buffer.seek(0)

    # 6️⃣ Upload to new S3 location
    output_key = f"{DEST_PREFIX}player_stats_{today}.parquet"
    s3.put_object(Bucket=DEST_BUCKET, Key=output_key, Body=buffer.getvalue())

    print(f"Saved processed file to s3://{DEST_BUCKET}/{output_key}")
    return {"status": "success", "output_key": output_key}
