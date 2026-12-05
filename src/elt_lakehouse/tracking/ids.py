from datetime import UTC, datetime
from uuid import uuid4


class IDGenerator:
    """
    A class to generate unique identifiers for entities in the ELT pipeline
    using UUID4, timezone-aware timestamps, stage name(eg. main_pipeline, gold_pipeline, etc.), and a random component.
    """

    @staticmethod
    def _build(prefix: str) -> str:
        """
        Generate a unique identifier for an entity.

        Args:
            prefix (str): The prefix for the unique identifier.

        Returns:
            str: A unique identifier string.

        """
        timestamp: str = datetime.now(UTC).strftime("%Y%m%d%H%M%SZ")
        random_component: str = uuid4().hex[
            :8
        ]  # firt 8 characters of a UUID4 hex string
        unique_id: str = f"{prefix}_{timestamp}_{random_component}"
        return unique_id

    @classmethod
    def run_id(cls) -> str:
        return cls._build(prefix="run")

    @classmethod
    def batch_id(cls) -> str:
        return cls._build(prefix="batch")

    @classmethod
    def execution_id(cls, stage: str) -> str:
        return cls._build(prefix=f"exec_{stage}")
