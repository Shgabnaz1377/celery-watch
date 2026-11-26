FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN useradd --create-home --uid 1000 watch && mkdir /data && chown watch /data
WORKDIR /app

COPY pyproject.toml ./
COPY celery_watch ./celery_watch
RUN pip install .

USER watch
EXPOSE 8000
ENV CW_HOST=0.0.0.0 CW_PORT=8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=2)"

CMD ["celery-watch"]
