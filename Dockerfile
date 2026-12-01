FROM python:3.12-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    libproj-dev proj-data \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN pip install uv && useradd -u 1000 -m appuser && chown -R appuser:appuser /app
USER appuser
ENV UV_CACHE_DIR=/tmp/uv-cache
COPY --chown=appuser:appuser . .
RUN uv sync --frozen
CMD ["uv", "run", "uvicorn", "ribeira_data_hub.main:app", "--host", "0.0.0.0", "--port", "8000"]
