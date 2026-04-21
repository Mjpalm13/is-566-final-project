#!/usr/bin/env sh
set -eu

export MCP_TRANSPORT="${MCP_TRANSPORT:-sse}"
export DBT_PROJECT_DIR="${DBT_PROJECT_DIR:-/app/dbt}"
export DBT_PROFILES_DIR="${DBT_PROFILES_DIR:-/app/dbt}"

echo "==> Seeding dbt project..."
uv run dbt seed --project-dir "$DBT_PROJECT_DIR" --profiles-dir "$DBT_PROFILES_DIR"

echo "==> Compiling dbt project to generate target/manifest.json..."
uv run dbt compile --project-dir "$DBT_PROJECT_DIR" --profiles-dir "$DBT_PROFILES_DIR"

echo "==> Starting dbt MCP server on port 8000..."
uv run dbt-mcp &
dbt_mcp_pid="$!"

# dbt-mcp binds to 127.0.0.1:8000. Docker port-mapping connects to the container's
# eth0 IP, so we forward <container_ip>:8000 -> 127.0.0.1:8000.
container_ip="$(uv run python -c "import socket; print(socket.gethostbyname(socket.gethostname()))")"
echo "==> Forwarding ${container_ip}:8000 -> 127.0.0.1:8000 ..."
socat "TCP-LISTEN:8000,bind=${container_ip},fork,reuseaddr" TCP:127.0.0.1:8000 &
socat_pid="$!"

wait "$dbt_mcp_pid" "$socat_pid"

