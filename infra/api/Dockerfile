# Upload API. Build from the project root:  docker build -f infra/api/Dockerfile .
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN useradd --system --uid 10001 --no-create-home atlas
WORKDIR /app

COPY infra/api/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Only what the API imports: no Spark, DuckDB or pandas.
COPY api/ api/
COPY ingestion/identity.py ingestion/identity.py
COPY ingestion/ingestors/file_types.py ingestion/ingestors/file_types.py
COPY ingestion/uploads/ ingestion/uploads/
COPY scripts/init_metadata.py scripts/identity_repository.py scripts/upload_sessions.py scripts/

USER atlas
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"
CMD ["uvicorn", "--factory", "api.app:create_app", "--host", "0.0.0.0", "--port", "8000"]
