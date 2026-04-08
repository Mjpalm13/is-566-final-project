FROM ghcr.io/astral-sh/uv:python3.11-bookworm-slim

WORKDIR /app

# Install dependencies first for better layer caching
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

# Copy the processor source
COPY . .

ENV PYTHONUNBUFFERED=1

CMD ["uv", "run", "python", "main.py"]
