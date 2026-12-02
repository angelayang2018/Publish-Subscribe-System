FROM python:3.12-slim
WORKDIR /srv/pubsub
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY servers.json .
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    PUBSUB_NETWORK=compose \
    PUBSUB_PEER_CA_FILE=/run/pubsub/ca.crt \
    PUBSUB_PEER_CERT_FILE=/run/pubsub/identity/tls.crt \
    PUBSUB_PEER_KEY_FILE=/run/pubsub/identity/tls.key
WORKDIR /srv/pubsub/app
CMD ["python", "-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log", "--ssl-certfile", "/run/pubsub/identity/tls.crt", "--ssl-keyfile", "/run/pubsub/identity/tls.key"]
