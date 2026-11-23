# Built from repo root via: docker build -f storage/Dockerfile -t emergency/storage:1.0 .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd -r -u 10001 appuser && mkdir -p /data && chown -R appuser /app /data
COPY --chown=appuser common ./common
COPY --chown=appuser storage ./storage
USER appuser
EXPOSE 8000
CMD ["uvicorn", "storage.app:app", "--host", "0.0.0.0", "--port", "8000"]
