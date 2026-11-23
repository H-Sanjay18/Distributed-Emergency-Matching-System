# Built from repo root via: docker build -f request_service/Dockerfile -t emergency/request-service:1.0 .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd -r -u 10001 appuser && chown -R appuser /app
COPY --chown=appuser common ./common
COPY --chown=appuser request_service ./request_service
USER appuser
EXPOSE 8000
CMD ["uvicorn", "request_service.app:app", "--host", "0.0.0.0", "--port", "8000"]
