
import os
import time
import requests
from dotenv import load_dotenv

load_dotenv()

TOKEN = os.environ["FOOTBALL_DATA_TOKEN"]
BASE_URL = "https://api.football-data.org/v4"

HEADERS = {"X-Auth-Token": TOKEN}

SEASONS = range(2023, 2027)

session = requests.Session()
session.headers.update(HEADERS)

for season in SEASONS:
    response = session.get(
        f"{BASE_URL}/competitions/BSA/matches",
        params={"season": season},
        timeout=30,
    )

    if response.status_code == 200:
        data = response.json()
        matches = data.get("matches", [])

        finished = sum(
            match.get("status") == "FINISHED"
            for match in matches
        )

        print(
            f"{season}: disponível | "
            f"{len(matches)} jogos | "
            f"{finished} finalizados"
        )

    else:
        print(
            f"{season}: HTTP {response.status_code}"
        )

    time.sleep(7)
