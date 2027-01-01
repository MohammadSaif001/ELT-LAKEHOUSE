FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
COPY data ./data
COPY config ./config
COPY contracts ./contracts
COPY dbt_gold ./dbt_gold
COPY metadata/README.md metadata/entities.yaml ./metadata/

RUN uv sync --frozen --no-dev

RUN python -c "from elt_lakehouse.spark.common.spark_session import create_spark_session; create_spark_session('warmup').stop()"

ENTRYPOINT ["elt"]
CMD ["--help"]