import hashlib
from datetime import UTC, datetime
from uuid import uuid4

STAGE_CODES: dict[str, str] = {
    "pool": "pol",
    "dataset": "dst",
    "bronze": "brz",
    "silver": "slv",
    "gold": "gld",
    "publish": "pub",
}


class IDGenerator:
    """
    Generate fixed-length (25-char) identifiers for ELT pipeline entities.

    Format: <type:3>_<scope:3>_<YYYYMMDD>_<hex:8>
    - run_id:       unique per pipeline run     (run_elt_YYYYMMDD_<uuid8>)
    - batch_id:     deterministic per window    (bat_day_YYYYMMDD_<sha256_8>)
    - execution_id: unique per stage attempt    (exe_<stg>_YYYYMMDD_<uuid8>)
    """

    @staticmethod
    def _build(prefix: str, scope: str, date_part: str, suffix: str) -> str:
        return f"{prefix}_{scope}_{date_part}_{suffix}"

    @staticmethod
    def _stage_code(stage: str) -> str:
        normalized = stage.strip().lower()
        return STAGE_CODES.get(normalized, normalized[:3].ljust(3, "x"))

    @classmethod
    def run_id(cls) -> str:
        date_part = datetime.now(UTC).strftime("%Y%m%d")
        return cls._build("run", "elt", date_part, uuid4().hex[:8])

    @classmethod
    def batch_id(cls, window: str | None = None) -> str:
        raw_window = window or datetime.now(UTC).strftime("%Y%m%d")
        date_part = raw_window.replace("-", "")[:8].ljust(8, "0")
        digest = hashlib.sha256(f"batch:{raw_window}".encode()).hexdigest()[:8]
        return cls._build("bat", "day", date_part, digest)

    @classmethod
    def execution_id(cls, stage: str) -> str:
        date_part = datetime.now(UTC).strftime("%Y%m%d")
        return cls._build("exe", cls._stage_code(stage), date_part, uuid4().hex[:8])
