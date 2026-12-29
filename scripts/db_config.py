import os
from pathlib import Path


def _load_dotenv() -> None:
    """Zero-dependency .env loader so scripts run out of the box locally."""
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def get_db_config() -> dict:
    _load_dotenv()
    password = os.environ.get("DB_PASSWORD")
    if not password:
        raise ValueError(
            "DB_PASSWORD environment variable is not set. "
            "Copy .env.example to .env and set DB_PASSWORD."
        )
    return {
        "host": os.environ.get("DB_HOST", "localhost"),
        "dbname": os.environ.get("DB_NAME", "customer_churn_db"),
        "user": os.environ.get("DB_USER", "churn_user"),
        "password": password,
        "port": int(os.environ.get("DB_PORT", "5432")),
    }
