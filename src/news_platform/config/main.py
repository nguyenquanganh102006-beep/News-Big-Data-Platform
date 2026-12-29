import os
from dotenv import load_dotenv

load_dotenv()

# env
PRODUCTION_ENV = os.getenv("PRODUCTION_ENV", "false").lower() == "true"
DEBUG = os.getenv("DEBUG", "false").lower() == "true"

# Folder structure
from pathlib import Path

PWD = os.environ.get("NEWS_PLATFORM_ROOT", str(Path(__file__).resolve().parents[3]))
DATA_DIR = os.path.join(PWD, "data")
DATA_ARTIFACTS_DIR = os.path.join(PWD, "data_artifacts")
DATA_BRONZE_DIR = os.path.join(DATA_DIR, "bronze")
DATA_SILVER_DIR = os.path.join(DATA_DIR, "silver")
DATA_GOLD_DIR = os.path.join(DATA_DIR, "gold")

# general constants
DEFAULT_STRING = "???"
