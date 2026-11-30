FROM python:3.12-slim
WORKDIR /app
COPY . .
RUN pip install uv && uv sync --frozen
USER 1000
CMD ["uv", "run", "uvicorn", "ribeira_data_hub.main:app", "--host", "0.0.0.0", "--port", "8000"]
