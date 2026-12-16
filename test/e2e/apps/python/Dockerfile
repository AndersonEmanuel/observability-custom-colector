FROM python:3.12-slim
RUN pip install --no-cache-dir \
    opentelemetry-sdk==1.29.0 \
    opentelemetry-exporter-otlp-proto-http==1.29.0
COPY app.py /app.py
CMD ["python", "/app.py"]

