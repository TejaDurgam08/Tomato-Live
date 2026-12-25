FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY tests ./tests

ENV PYTHONUNBUFFERED=1
ENV DATABASE_PATH=/data/tomato.db
ENV ENABLE_EVAL_HOOKS=true
ENV PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test

RUN mkdir -p /data

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
