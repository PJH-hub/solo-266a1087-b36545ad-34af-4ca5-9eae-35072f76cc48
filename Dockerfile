# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PRICE_DEMO_DB=/app/data/pricecopy.db

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
COPY seed ./seed
COPY templates ./templates
COPY static ./static

RUN mkdir -p /app/data
VOLUME /app/data

EXPOSE 5000
HEALTHCHECK --interval=20s --timeout=3s --start-period=5s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:5000/healthz').status==200 else 1)"

# Flask 内置服务器足以支撑单值班员演练；gunicorn 亦可（见 compose.yml 注释）
CMD ["python", "app.py"]
