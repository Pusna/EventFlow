FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

EXPOSE 8080

CMD ["sh", "-c", "alembic -c src/worker/alembic.ini upgrade head && uvicorn src.worker.main:app --host 0.0.0.0 --port 8080"]
