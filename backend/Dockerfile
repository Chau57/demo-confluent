FROM python:3.11-slim
RUN useradd -m -u 1001 appuser
WORKDIR /app
COPY backend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chown=appuser:appuser backend/ .
COPY --chown=appuser:appuser alembic.ini /app/alembic.ini
COPY --chown=appuser:appuser db/alembic/ /app/db/alembic/
COPY --chown=appuser:appuser db/migrations/ /app/db/migrations/
USER 1001
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
