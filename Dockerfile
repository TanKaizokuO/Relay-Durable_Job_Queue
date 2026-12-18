FROM ghcr.io/astral-sh/uv:0.11.5 AS uv
FROM python:3.11-slim

COPY --from=uv /uv /uvx /bin/
WORKDIR /app
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 PATH="/app/.venv/bin:$PATH"
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev && \
    useradd --create-home --uid 10001 relay
USER relay
CMD ["python", "-m", "relay", "api", "--host", "0.0.0.0"]
