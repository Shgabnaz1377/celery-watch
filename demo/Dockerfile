FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN useradd --create-home --uid 1000 demo
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tasks.py producer.py ./
USER demo

# docker-compose overrides the command for workers and the producer.
CMD ["celery", "-A", "tasks", "worker", "-E", "--loglevel=INFO"]
