FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    HARVEST_DB_PATH=/app/var/harvester_index.db \
    HARVEST_CONFIG_DIR=/app/configs

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY docs ./docs
COPY tests ./tests

RUN mkdir -p /app/var

EXPOSE 8000

CMD ["python", "-m", "harvester_slot_index.server", "--host", "0.0.0.0", "--port", "8000"]
