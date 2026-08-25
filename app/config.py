import os
import pathlib

BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
DB_PATH = os.environ.get("EVENT_REPLAY_DB", str(BASE_DIR / "data" / "event_replay.db"))
MAIN_BRANCH = "main"
