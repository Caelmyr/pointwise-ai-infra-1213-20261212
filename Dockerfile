FROM python:3.11-slim

WORKDIR /app
COPY . /app
ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1
EXPOSE 24485
CMD ["python3", "-m", "auditpulse", "--db", "/tmp/auditpulse.db", "serve", "--host", "0.0.0.0", "--port", "24485"]
