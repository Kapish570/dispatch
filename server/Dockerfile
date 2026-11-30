# Один образ для app-a, app-b, publisher, worker, шлюзів, dpc, вузлів Ray і координаторів (як у каркасі DPC:
# клієнт і кластер Ray мають однакові Python і Ray). Команда в compose.yaml вибирає процес. Залежності — uv.lock.
FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/srv/.venv/bin:$PATH" \
    PYTHONPATH=/srv
WORKDIR /srv

COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev

COPY dispatch ./dispatch
RUN mkdir -p /faults

EXPOSE 8000
CMD ["uvicorn", "dispatch.web_main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log", \
     "--timeout-graceful-shutdown", "25"]
