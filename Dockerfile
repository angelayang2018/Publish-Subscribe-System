FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv/pubsub
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY servers.json .
COPY app/ app/

WORKDIR /srv/pubsub/app
CMD ["python", "-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
