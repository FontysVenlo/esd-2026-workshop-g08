FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    BACKSTAGE_FUNCTIONS=/workspace \
    BACKSTAGE_STATE=/state \
    BACKSTAGE_STARTERS=/opt/backstage/starters

WORKDIR /opt/backstage
COPY platform/requirements.txt .
RUN pip install -r requirements.txt

COPY platform/ ./
COPY functions/ ./starters/

EXPOSE 7070 7071
HEALTHCHECK --interval=2s --timeout=3s --retries=30 --start-period=5s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:7070/_api/state', timeout=2)"

CMD ["python", "-m", "stagehand.main"]
