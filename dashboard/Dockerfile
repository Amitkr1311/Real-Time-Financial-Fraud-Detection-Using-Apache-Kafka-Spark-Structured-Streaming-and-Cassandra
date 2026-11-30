FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY dashboard/requirements.txt /app/dashboard/requirements.txt
RUN python -m pip install --no-cache-dir --index-url https://pypi.org/simple \
    -r /app/dashboard/requirements.txt

ENV PYTHONPATH=/app

COPY dashboard /app/dashboard
COPY simulator /app/simulator

EXPOSE 8501

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
