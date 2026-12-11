FROM python:3.11-slim

WORKDIR /app
COPY server.py ./
COPY src ./src

ENV SAN_DATA_DIR=/data \
    SAN_HOST=0.0.0.0 \
    SAN_PORT=8080 \
    PYTHONUNBUFFERED=1

RUN mkdir -p /data && useradd -r -u 10001 san && chown -R san /data
USER san

VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=3s --retries=5 \
    CMD python3 -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=2)"

CMD ["python3", "server.py"]
