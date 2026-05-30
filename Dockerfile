# syntax=docker/dockerfile:1.6

# ── Stage 1: install dependencies into a virtualenv ─────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

COPY pyproject.toml uv.lock* ./

RUN uv sync --frozen --no-dev 2>/dev/null || uv sync --no-dev

# ── Stage 2: local dev (docker-compose) — uv + venv for bind mounts + uv run
FROM builder AS dev

WORKDIR /app

COPY . .

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["uv", "run", "uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8000"]

# ── Stage 3: production — venv + app only, non-root (default build target) ─
FROM python:3.12-slim AS runtime

WORKDIR /app

RUN useradd --create-home --uid 1000 --shell /bin/bash appuser

COPY --from=builder /app/.venv /app/.venv

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY backend ./backend
COPY frontend ./frontend

USER appuser

EXPOSE 8000

CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8000"]
