# Development base: python:3.11-slim (Docker Hub, no auth required for local prototype)
# Production recommendation: registry.redhat.io/ubi9/python-311-minimal (requires Red Hat login)
FROM python:3.11-slim

# Run the application as a non-root user
RUN useradd -m -u 1001 appuser

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=appuser:appuser . .

USER 1001

EXPOSE 8000

# 0.0.0.0 required for Docker port-forwarding; not exposed beyond localhost on host
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
