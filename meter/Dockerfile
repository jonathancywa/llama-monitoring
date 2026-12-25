# llama-tokmeter — permanent token counter for llama.cpp (meter.py v5).
#
# Built and pushed by .gitea/workflows/publish-image.yml (Gitea Actions) on
# every git tag v* to the local registry <REGISTRY_IP>:5000 (plain HTTP,
# anonymous push allowed). Unraid side: pull the image and run it with the
# same environment variables as meter.py; /state must be a persistent volume
# so the permanent totals survive container recreation.
#
# Local build example (registry declared as insecure in dockerd):
#   docker build -t <REGISTRY_IP>:5000/llama-tokmeter:dev meter/
FROM python:3.12-alpine

COPY meter.py /meter.py

ENV STATE_DIR=/state \
    PORT=9101 \
    ATTRIB_ENABLED=true \
    AUDIT_LOG_PATH=/audit/audit.log \
    N8N_DB_PATH=/n8n-db/database.sqlite

WORKDIR /state
VOLUME /state
EXPOSE 9101

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
  CMD wget -qO- http://127.0.0.1:9101/metrics > /dev/null 2>&1 || exit 1

CMD ["python", "/meter.py"]
