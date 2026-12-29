# FinRisk T6 fin-api image (NO `# syntax=` directive: avoid Docker Hub frontend fetch timeouts)
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Asia/Shanghai

WORKDIR /app

COPY requirements.txt requirements-dev.txt ./
# Pytest is a fixed dev dependency baked into the image (task_dag T6 requirement).
RUN pip install --no-cache-dir -i https://repo.huaweicloud.com/repository/pypi/simple --extra-index-url https://pypi.org/simple -r requirements-dev.txt

COPY app ./app
COPY tests ./tests

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
  CMD python -c "import urllib.request; assert urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3).status == 200"

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]