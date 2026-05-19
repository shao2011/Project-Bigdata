FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir --progress-bar off -r requirements.txt

COPY db_consumer.py .
COPY telegram_alert_consumer.py .

CMD ["python", "db_consumer.py"]
