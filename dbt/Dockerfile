FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy

WORKDIR /app/dbt

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      socat \
    && rm -rf /var/lib/apt/lists/*

# Install uv (fast Python package manager)
RUN curl -LsSf https://astral.sh/uv/install.sh | sh
ENV PATH="/root/.local/bin:${PATH}"

COPY pyproject.toml uv.lock /app/dbt/
RUN uv sync --frozen --no-dev

COPY . /app/dbt

RUN chmod +x /app/dbt/entrypoint.sh

EXPOSE 8000

ENTRYPOINT ["/app/dbt/entrypoint.sh"]

