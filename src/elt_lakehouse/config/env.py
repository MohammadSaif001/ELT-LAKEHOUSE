import os

from dotenv import load_dotenv

load_dotenv()  # Load environment variables from .env file


def env_int_override(name: str, default: int) -> int:
    """Override an integer environment variable if present."""
    raw = os.environ.get(name, "").strip()

    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from None
    if value <= 0:
        raise ValueError(f"{name} must be positive, got {value}")
    return value
