# Slim ARM64-friendly image for the always-on TTC collector (runs on t4g.nano).
FROM python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.7.12 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src

RUN uv venv /opt/venv \
    && VIRTUAL_ENV=/opt/venv uv pip install --no-cache .

FROM python:3.12-slim AS runtime

RUN groupadd --system --gid 10001 collector \
    && useradd --system --uid 10001 --gid collector --create-home collector \
    && mkdir -p /data \
    && chown collector:collector /data

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    DATA_DIR="/data"

USER collector
WORKDIR /data

ENTRYPOINT ["transit-grade-collector"]
