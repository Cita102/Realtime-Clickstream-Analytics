"""Host-side settings: loads the repository's `.env` (see `.env.example`) and builds the PostgreSQL DSN.

Environment variables that are already set win over `.env`.
"""
import os
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]


def load_dotenv(path=PROJECT / ".env"):
    """Load KEY=VALUE lines from the repository's .env into os.environ (existing variables win)."""
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_dotenv()

PG_DSN = (f"host={os.environ.get('PG_HOST', 'localhost')} port={os.environ.get('PG_PORT', '5432')} "
          f"dbname={os.environ.get('PG_DATABASE', 'postgres')} user={os.environ.get('PG_USER', 'postgres')} "
          f"password={os.environ.get('PG_PASSWORD', '')}")
